use serde::de::{self, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt::{Display, Formatter, Result as FmtResult};
use thiserror::Error;

use crate::domain::utils::JsonMap;

#[derive(Debug, Error)]
pub enum ReadinessFormulaError {
    #[error("'id' value must be a non-empty string")]
    InvalidId,
    #[error("'id' value must not be empty")]
    EmptyId,
    #[error("unknown trigger expression key: '<redacted>'")]
    UnknownKey,
    #[error("'match' can only accompany 'event'")]
    MatchRequiresEvent,
    #[error("trigger expression must not be empty")]
    EmptyExpression,
    #[error("'event', '$and', '$or' and '$not' are mutually exclusive")]
    MultipleExpressions,
    #[error("'event' value must be a string")]
    EventMustBeString,
    #[error("'event' value must not be empty")]
    EmptyEvent,
    #[error("'$and' trigger expression must have at least one child")]
    EmptyAnd,
    #[error("'$or' trigger expression must have at least one child")]
    EmptyOr,
    #[error("'<redacted>' value must be an object")]
    MatchMustBeObject,
    #[error("'<redacted>' value must be an array")]
    ChildrenMustBeArray,
    #[error(
        "'$not' is not a trigger combinator: activating on the absence of an event has no durable transition. Negate inside 'match' instead"
    )]
    NotIsNotDurable,
    #[error(transparent)]
    InvalidChild(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadinessFormula {
    Event {
        id: String,
        event: String,
        r#match: Option<JsonMap>,
    },
    All(Vec<ReadinessFormula>),
    Any(Vec<ReadinessFormula>),
}

impl ReadinessFormula {
    pub fn event(name: impl Into<String>) -> Self {
        ReadinessFormula::Event {
            id: ReadinessFormula::new_trigger_id(),
            event: name.into(),
            r#match: None,
        }
    }

    pub fn event_with_id(id: impl Into<String>, name: impl Into<String>) -> Self {
        ReadinessFormula::Event {
            id: id.into(),
            event: name.into(),
            r#match: None,
        }
    }

    pub fn with_match(self, predicate: JsonMap) -> Self {
        self.with_match_if_present(Some(predicate))
    }

    pub fn with_match_if_present(self, predicate: Option<JsonMap>) -> Self {
        match self {
            Self::Event { id, event, .. } => Self::Event {
                id,
                event,
                r#match: predicate,
            },
            other => other,
        }
    }

    pub(crate) fn from_wire_map(
        mut entries: serde_json::Map<String, Value>,
    ) -> Result<Self, ReadinessFormulaError> {
        let id = match entries.remove("id") {
            Some(Value::String(id)) if !id.trim().is_empty() => id,
            Some(_) => return Err(ReadinessFormulaError::InvalidId),
            None => ReadinessFormula::new_trigger_id(),
        };
        let r#match = ReadinessFormula::take_predicate(&mut entries, "match")?;
        let event = entries.remove("event");
        let and = entries.remove("$and");
        let or = entries.remove("$or");
        let not = entries.remove("$not");

        if let Some(_key) = entries.keys().next() {
            return Err(ReadinessFormulaError::UnknownKey);
        }

        let exclusive = [event.is_some(), and.is_some(), or.is_some(), not.is_some()]
            .into_iter()
            .filter(|present| *present)
            .count();
        if r#match.is_some() && event.is_none() {
            return Err(ReadinessFormulaError::MatchRequiresEvent);
        }
        if exclusive == 0 {
            return Err(ReadinessFormulaError::EmptyExpression);
        }
        if exclusive > 1 {
            return Err(ReadinessFormulaError::MultipleExpressions);
        }

        if let Some(event) = event {
            let Value::String(event) = event else {
                return Err(ReadinessFormulaError::EventMustBeString);
            };
            let event = event.trim();
            if event.is_empty() {
                return Err(ReadinessFormulaError::EmptyEvent);
            }
            return Ok(ReadinessFormula::Event {
                id,
                event: event.to_string(),
                r#match,
            });
        }
        if let Some(value) = and {
            return Ok(ReadinessFormula::All(ReadinessFormula::trigger_children(
                value, "$and",
            )?));
        }
        if let Some(value) = or {
            return Ok(ReadinessFormula::Any(ReadinessFormula::trigger_children(
                value, "$or",
            )?));
        }
        Err(ReadinessFormulaError::NotIsNotDurable)
    }
}

impl Serialize for ReadinessFormula {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            ReadinessFormula::Event { id, event, r#match } => {
                let mut map = serializer.serialize_map(Some(2 + usize::from(r#match.is_some())))?;
                map.serialize_entry("id", id)?;
                map.serialize_entry("event", event)?;
                if let Some(predicate) = r#match {
                    map.serialize_entry("match", predicate)?;
                }
                map.end()
            }
            ReadinessFormula::All(children) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("$and", children)?;
                map.end()
            }
            ReadinessFormula::Any(children) => {
                let mut map = serializer.serialize_map(Some(1))?;
                map.serialize_entry("$or", children)?;
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for ReadinessFormula {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct TriggerVisitor;

        impl<'de> Visitor<'de> for TriggerVisitor {
            type Value = ReadinessFormula;

            fn expecting(&self, formatter: &mut Formatter) -> FmtResult {
                formatter.write_str("a trigger expression object")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut entries = serde_json::Map::new();
                while let Some((key, value)) = map.next_entry::<String, Value>()? {
                    if entries.insert(key.clone(), value).is_some() {
                        return Err(de::Error::custom(format!(
                            "duplicate trigger expression key: '{key}'"
                        )));
                    }
                }
                if entries.is_empty() {
                    return Err(de::Error::custom("trigger expression must not be empty"));
                }

                ReadinessFormula::from_wire_map(entries).map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_map(TriggerVisitor)
    }
}

impl ReadinessFormula {
    pub fn validate(&self) -> Result<(), ReadinessFormulaError> {
        match self {
            ReadinessFormula::Event { id, event, .. } => {
                if id.trim().is_empty() {
                    Err(ReadinessFormulaError::EmptyId)
                } else if event.trim().is_empty() {
                    Err(ReadinessFormulaError::EmptyEvent)
                } else {
                    Ok(())
                }
            }
            ReadinessFormula::All(children) => {
                if children.is_empty() {
                    return Err(ReadinessFormulaError::EmptyAnd);
                }
                for child in children {
                    child.validate()?;
                }
                Ok(())
            }
            ReadinessFormula::Any(children) => {
                if children.is_empty() {
                    return Err(ReadinessFormulaError::EmptyOr);
                }
                for child in children {
                    child.validate()?;
                }
                Ok(())
            }
        }
    }

    pub fn is_simple_event(&self) -> bool {
        matches!(self, ReadinessFormula::Event { .. })
    }

    pub fn events(&self) -> Vec<&str> {
        let mut events = Vec::new();
        self.for_each_leaf(&mut |event, _| events.push(event));
        events
    }

    pub fn for_each_leaf<'a>(&'a self, visit: &mut impl FnMut(&'a str, Option<&'a JsonMap>)) {
        self.for_each_leaf_with_id(&mut |_, event, predicate| visit(event, predicate));
    }

    pub fn for_each_leaf_with_id<'a>(
        &'a self,
        visit: &mut impl FnMut(&'a str, &'a str, Option<&'a JsonMap>),
    ) {
        match self {
            Self::Event { id, event, r#match } => visit(id, event, r#match.as_ref()),
            Self::All(children) | Self::Any(children) => {
                for child in children {
                    child.for_each_leaf_with_id(visit);
                }
            }
        }
    }

    pub fn any_leaf(&self, predicate: &mut impl FnMut(&str, Option<&JsonMap>) -> bool) -> bool {
        match self {
            Self::Event { event, r#match, .. } => predicate(event, r#match.as_ref()),
            Self::All(children) | Self::Any(children) => {
                children.iter().any(|child| child.any_leaf(predicate))
            }
        }
    }

    pub fn leaf_count(&self) -> usize {
        let mut count = 0;
        self.for_each_leaf(&mut |_, _| count += 1);
        count
    }

    pub fn match_predicates(&self) -> Vec<&JsonMap> {
        let mut out = Vec::new();
        self.for_each_leaf(&mut |_, predicate| out.extend(predicate));
        out
    }
}

impl Display for ReadinessFormula {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            ReadinessFormula::Event {
                id: _,
                event,
                r#match: None,
            } => write!(f, "event: {event}"),
            ReadinessFormula::Event {
                event,
                r#match: Some(_),
                ..
            } => write!(f, "event: {event} if match"),
            ReadinessFormula::All(children) => {
                ReadinessFormula::write_children(f, "$and", children)
            }
            ReadinessFormula::Any(children) => ReadinessFormula::write_children(f, "$or", children),
        }
    }
}

impl ReadinessFormula {
    fn new_trigger_id() -> String {
        format!("trigger:{}", uuid::Uuid::new_v4())
    }

    fn write_children(
        formatter: &mut Formatter<'_>,
        operator: &str,
        children: &[ReadinessFormula],
    ) -> FmtResult {
        write!(formatter, "{operator}[")?;
        for (index, child) in children.iter().enumerate() {
            if index > 0 {
                write!(formatter, ", ")?;
            }
            write!(formatter, "{child}")?;
        }
        write!(formatter, "]")
    }

    fn take_predicate(
        entries: &mut serde_json::Map<String, Value>,
        key: &str,
    ) -> Result<Option<JsonMap>, ReadinessFormulaError> {
        match entries.remove(key) {
            Some(Value::Object(predicate)) => Ok(Some(predicate)),
            Some(_) => Err(ReadinessFormulaError::MatchMustBeObject),
            None => Ok(None),
        }
    }

    fn trigger_children(
        value: Value,
        _key: &str,
    ) -> Result<Vec<ReadinessFormula>, ReadinessFormulaError> {
        let Value::Array(items) = value else {
            return Err(ReadinessFormulaError::ChildrenMustBeArray);
        };
        items
            .into_iter()
            .map(|item| serde_json::from_value::<ReadinessFormula>(item).map_err(Into::into))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{JsonMap, ReadinessFormula, ReadinessFormulaError, Value};
    use serde_json::json;

    fn parse(value: Value) -> ReadinessFormula {
        serde_json::from_value(value).expect("trigger")
    }

    fn round_trip(value: Value) -> Value {
        serde_json::to_value(parse(value)).expect("serialize")
    }

    fn try_parse(value: serde_json::Value) -> Result<ReadinessFormula, serde_json::Error> {
        serde_json::from_value(value)
    }

    #[test]
    fn a_boolean_trigger_renders_every_child_in_order() {
        // Arrange
        let expression = parse(json!({"$or": [
            {"id": "t-1", "event": "node.a.succeeded"},
            {"id": "t-2", "event": "node.b.succeeded"}
        ]}));

        // Act
        let rendered = expression.to_string();

        // Assert
        assert!(rendered.contains(", "));
    }

    #[test]
    fn a_match_that_is_not_an_object_is_rejected() {
        // Arrange
        let wire = json!({"event": "node.a.succeeded", "match": 1});

        // Act
        let result = serde_json::from_value::<ReadinessFormula>(wire);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_trigger_expression_renders_its_display_form_for_every_shape() {
        // Arrange
        let plain = ReadinessFormula::event_with_id("t-1", "a");
        let matched = ReadinessFormula::event_with_id("t-2", "b")
            .with_match(JsonMap::from_iter([("k".to_string(), json!(1))]));
        let all = ReadinessFormula::All(vec![plain.clone()]);
        let any = ReadinessFormula::Any(vec![plain.clone()]);

        // Act
        let rendered: Vec<String> = [&plain, &matched, &all, &any]
            .iter()
            .map(ToString::to_string)
            .collect();

        // Assert
        assert_eq!(rendered[0], "event: a");
        assert_eq!(rendered[1], "event: b if match");
        assert!(rendered[2].contains("$and"));
        assert!(rendered[3].contains("$or"));
    }

    #[test]
    fn a_combinator_with_valid_children_passes_validation() {
        // Arrange
        let expression = ReadinessFormula::Any(vec![
            ReadinessFormula::event_with_id("t-1", "a"),
            ReadinessFormula::All(vec![ReadinessFormula::event_with_id("t-2", "b")]),
        ]);

        // Act
        let result = expression.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn a_simple_event_is_distinguished_from_a_combinator() {
        // Arrange
        let leaf = ReadinessFormula::event_with_id("t-1", "a");
        let combinator = ReadinessFormula::All(vec![leaf.clone()]);

        // Act
        let leaf_simple = leaf.is_simple_event();
        let combinator_simple = combinator.is_simple_event();

        // Assert
        assert!(leaf_simple);
        assert!(!combinator_simple);
    }

    #[test]
    fn any_leaf_stops_at_the_first_match() {
        // Arrange
        let expression = ReadinessFormula::Any(vec![
            ReadinessFormula::event_with_id("t-1", "a"),
            ReadinessFormula::event_with_id("t-2", "b"),
        ]);

        // Act
        let found = expression.any_leaf(&mut |event, _| event == "b");
        let missing = expression.any_leaf(&mut |event, _| event == "z");

        // Assert
        assert!(found);
        assert!(!missing);
    }

    #[test]
    fn a_trigger_expression_renders_a_debug_form_for_every_shape() {
        // Arrange
        let leaf = ReadinessFormula::event_with_id("t-1", "a");
        let all = ReadinessFormula::All(vec![leaf.clone()]);
        let any = ReadinessFormula::Any(vec![leaf.clone()]);

        // Act
        let rendered: Vec<String> = [&leaf, &all, &any]
            .iter()
            .map(|expression| format!("{expression:?}"))
            .collect();

        // Assert
        assert!(rendered.iter().all(|text| !text.is_empty()));
    }

    #[test]
    fn a_combinator_child_that_is_not_a_trigger_object_is_rejected() {
        // Arrange
        let and = json!({"$and": [1]});
        let or = json!({"$or": {"event": "a"}});

        // Act
        let and_result = try_parse(and);
        let or_result = try_parse(or);

        // Assert
        assert!(and_result.is_err());
        assert!(or_result.is_err());
    }

    #[test]
    fn a_trigger_expression_validates_its_identifiers_and_children() {
        // Arrange
        let valid = ReadinessFormula::event_with_id("t-1", "a");
        let blank_id = ReadinessFormula::Event {
            id: "  ".into(),
            event: "a".into(),
            r#match: None,
        };
        let blank_event = ReadinessFormula::Event {
            id: "t-1".into(),
            event: "  ".into(),
            r#match: None,
        };

        // Act
        let valid_result = valid.validate();
        let id_result = blank_id.validate();
        let event_result = blank_event.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert!(matches!(id_result, Err(ReadinessFormulaError::EmptyId)));
        assert!(matches!(
            event_result,
            Err(ReadinessFormulaError::EmptyEvent)
        ));
    }

    #[test]
    fn an_empty_combinator_is_rejected_and_its_children_are_validated() {
        // Arrange
        let empty_all = ReadinessFormula::All(Vec::new());
        let empty_any = ReadinessFormula::Any(Vec::new());
        let bad_child = ReadinessFormula::All(vec![ReadinessFormula::Event {
            id: "  ".into(),
            event: "a".into(),
            r#match: None,
        }]);
        let valid = ReadinessFormula::Any(vec![ReadinessFormula::event_with_id("t-1", "a")]);

        // Act
        let results = [
            empty_all.validate(),
            empty_any.validate(),
            bad_child.validate(),
            valid.validate(),
        ];

        // Assert
        assert!(results[0].is_err());
        assert!(results[1].is_err());
        assert!(results[2].is_err());
        assert!(results[3].is_ok());
    }

    #[test]
    fn a_wire_form_that_is_not_an_object_is_rejected() {
        // Arrange
        let wire = json!([{"event": "a"}]);

        // Act
        let result = try_parse(wire);

        // Assert
        assert!(result.is_err_and(|error| error.to_string().contains("trigger expression object")));
    }

    #[test]
    fn a_combinator_child_that_is_not_an_object_is_rejected() {
        // Arrange
        let wire = json!({"$and": ["a"]});

        // Act
        let result = try_parse(wire);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_generated_trigger_identifier_is_unique() {
        // Arrange
        let first = ReadinessFormula::event("a");
        let second = ReadinessFormula::event("a");

        // Act
        let mut ids: Vec<String> = Vec::new();
        for expression in [&first, &second] {
            expression.for_each_leaf_with_id(&mut |id, _, _| ids.push(id.to_string()));
        }

        // Assert
        assert_ne!(ids[0], ids[1]);
        assert!(ids[0].starts_with("trigger:"));
    }

    #[test]
    fn a_predicate_is_only_attached_to_an_event_leaf() {
        // Arrange
        let leaf = ReadinessFormula::event_with_id("t-1", "a");
        let combinator = ReadinessFormula::All(vec![leaf.clone()]);
        let predicate = JsonMap::from_iter([("k".to_string(), json!(1))]);

        // Act
        let with_predicate = leaf.with_match(predicate.clone());
        let untouched = combinator.clone().with_match(predicate);
        let cleared = with_predicate.clone().with_match_if_present(None);

        // Assert
        assert!(matches!(
            with_predicate,
            ReadinessFormula::Event {
                r#match: Some(_),
                ..
            }
        ));
        assert_eq!(untouched, combinator);
        assert!(matches!(
            cleared,
            ReadinessFormula::Event { r#match: None, .. }
        ));
    }

    #[test]
    fn a_leaf_round_trips_through_its_wire_form() {
        // Arrange
        let wire = json!({"id": "t-1", "event": "node.a.finished", "match": {"k": 1}});

        // Act
        let parsed = try_parse(wire.clone()).expect("parses");
        let encoded = serde_json::to_value(&parsed).expect("serialize");

        // Assert
        assert_eq!(encoded, wire);
    }

    #[test]
    fn a_leaf_without_an_identifier_is_given_one() {
        // Arrange
        let wire = json!({"event": "a"});

        // Act
        let parsed = try_parse(wire).expect("parses");

        // Assert
        assert!(matches!(
            parsed,
            ReadinessFormula::Event { ref id, .. } if id.starts_with("trigger:")
        ));
    }

    #[test]
    fn an_identifier_that_is_not_a_non_empty_string_is_rejected() {
        // Arrange
        let numeric = json!({"id": 1, "event": "a"});
        let blank = json!({"id": "  ", "event": "a"});

        // Act
        let numeric_result = try_parse(numeric);
        let blank_result = try_parse(blank);

        // Assert
        assert!(numeric_result.is_err());
        assert!(blank_result.is_err_and(|error| error.to_string().contains("non-empty string")));
    }

    #[test]
    fn a_predicate_without_an_event_is_rejected() {
        // Arrange
        let wire = json!({"match": {"k": 1}, "$and": [{"event": "a"}]});

        // Act
        let result = try_parse(wire);

        // Assert
        assert!(result.is_err_and(|error| error.to_string().contains("can only accompany")));
    }

    #[test]
    fn an_empty_or_ambiguous_expression_is_rejected() {
        // Arrange
        let empty = json!({});
        let only_id = json!({"id": "t-1"});
        let ambiguous = json!({"event": "a", "$and": [{"event": "b"}]});

        // Act
        let empty_result = try_parse(empty);
        let only_id_result = try_parse(only_id);
        let ambiguous_result = try_parse(ambiguous);

        // Assert
        assert!(empty_result.is_err());
        assert!(only_id_result.is_err_and(|error| error.to_string().contains("must not be empty")));
        assert!(
            ambiguous_result.is_err_and(|error| error.to_string().contains("mutually exclusive"))
        );
    }

    #[test]
    fn an_event_that_is_not_a_non_empty_string_is_rejected() {
        // Arrange
        let numeric = json!({"event": 1});
        let blank = json!({"event": "   "});

        // Act
        let numeric_result = try_parse(numeric);
        let blank_result = try_parse(blank);

        // Assert
        assert!(numeric_result.is_err_and(|error| error.to_string().contains("must be a string")));
        assert!(blank_result.is_err_and(|error| error.to_string().contains("must not be empty")));
    }

    #[test]
    fn an_unknown_key_is_rejected() {
        // Arrange
        let wire = json!({"event": "a", "nope": 1});

        // Act
        let result = try_parse(wire);

        // Assert
        assert!(
            result.is_err_and(|error| error.to_string().contains("unknown trigger expression key"))
        );
    }

    #[test]
    fn a_negation_is_rejected_because_it_has_no_durable_transition() {
        // Arrange
        let wire = json!({"$not": {"event": "a"}});

        // Act
        let result = try_parse(wire);

        // Assert
        assert!(result.is_err_and(|error| error.to_string().contains("not a trigger combinator")));
    }

    #[test]
    fn both_combinators_round_trip_through_their_wire_form() {
        // Arrange
        let all = json!({"$and": [{"id": "t-1", "event": "a"}]});
        let any = json!({"$or": [{"id": "t-2", "event": "b"}]});

        // Act
        let parsed_all = try_parse(all.clone()).expect("parses");
        let parsed_any = try_parse(any.clone()).expect("parses");
        let encoded_all = serde_json::to_value(&parsed_all).expect("serialize");
        let encoded_any = serde_json::to_value(&parsed_any).expect("serialize");

        // Assert
        assert!(matches!(parsed_all, ReadinessFormula::All(_)));
        assert!(matches!(parsed_any, ReadinessFormula::Any(_)));
        assert_eq!(encoded_all, all);
        assert_eq!(encoded_any, any);
    }

    #[test]
    fn a_duplicate_key_in_the_wire_form_is_rejected() {
        // Arrange
        let wire = r#"{"event": "a", "event": "b"}"#;

        // Act
        let result = serde_json::from_str::<ReadinessFormula>(wire);

        // Assert
        assert!(result.is_err_and(|error| error.to_string().contains("duplicate")));
    }

    #[test]
    fn event_with_match_round_trips() {
        // Arrange
        let value = json!({
            "id": "trigger:normalize-completed",
            "event": "node.normalize.succeeded",
            "match": {
                "$and": [
                    { "$eq": ["@node.normalize.output.valid", true] },
                    { "$gt": ["@node.normalize.output.total", 0] }
                ]
            }
        });

        // Act
        let round_tripped = round_trip(value.clone());

        // Assert
        assert_eq!(round_tripped, value);
    }

    #[test]
    fn event_combinators_round_trip_with_dollar_operators() {
        // Arrange
        let value = json!({
            "$and": [
                {
                    "id": "trigger:normalize-completed",
                    "event": "node.normalize.succeeded",
                    "match": { "$eq": ["@node.normalize.output.valid", true] }
                },
                {
                    "id": "trigger:validate-completed",
                    "event": "node.validate.succeeded",
                    "match": {
                        "$or": [
                            { "$eq": ["@node.validate.output.approved", true] },
                            { "$eq": ["@node.validate.output.manual", true] }
                        ]
                    }
                }
            ]
        });

        // Act
        let round_tripped = round_trip(value.clone());

        // Assert
        assert_eq!(round_tripped, value);
    }

    #[test]
    fn the_not_combinator_is_rejected_with_its_reason() {
        // Arrange
        let error = serde_json::from_value::<ReadinessFormula>(
            json!({"$not": {"event": "node.A.succeeded"}}),
        )
        .expect_err("$not ya no es un combinador de trigger");

        // Act
        let message = error.to_string();

        // Assert
        assert!(message.contains("$not"), "{message}");
        assert!(message.contains("no durable transition"), "{message}");
        assert!(message.contains("match"), "{message}");
    }

    #[test]
    fn conditions_must_be_nested_in_match() {
        // Arrange
        let error = serde_json::from_value::<ReadinessFormula>(json!({
            "event": "node.validate.succeeded",
            "$or": [{ "$eq": ["@node.validate.output.ok", true] }]
        }))
        .unwrap_err()
        // Act
        .to_string();

        // Assert
        assert!(error.contains("mutually exclusive"), "{error}");
    }

    #[test]
    fn trigger_combinators_are_mutually_exclusive() {
        // Arrange
        let error = serde_json::from_value::<ReadinessFormula>(json!({
            "event": "node.a.succeeded",
            "$and": [{ "event": "node.b.succeeded" }]
        }))
        .unwrap_err()
        // Act
        .to_string();

        // Assert
        assert!(error.contains("mutually exclusive"), "{error}");
    }

    #[test]
    fn non_canonical_authoring_keys_are_rejected() {
        // Arrange
        let values = [
            json!({ "after": "prepare" }),
            json!({ "when": "workflow.started" }),
            json!({ "all": [{ "event": "node.a.succeeded" }] }),
        ];

        // Act
        let rejected =
            values.map(|value| serde_json::from_value::<ReadinessFormula>(value).is_err());

        // Assert
        assert_eq!(rejected, [true; 3]);
    }
}
