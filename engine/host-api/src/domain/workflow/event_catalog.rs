use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

use crate::domain::error::{CoreError, ValidationIssue};
use crate::domain::node::Operation;
use crate::domain::utils::{Component, JsonMap};
use crate::domain::workflow::{SchemaLimits, SchemaValidator};
use crate::domain::workflow::{TriggerSource, WorkflowDocument};

pub const EVENT_CATALOG_SCHEMA_VERSION: u32 = 1;
pub const EVENT_CATALOG_DIGEST_PREFIX: &str = "flektor.event-catalog.v1\0";
pub const MAX_EVENT_DEFINITIONS: usize = 256;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EventSchema(pub JsonMap);

impl EventSchema {
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn new(value: Value) -> Result<Self, EventCatalogError> {
        let schema =
            value
                .as_object()
                .cloned()
                .ok_or_else(|| EventCatalogError::InvalidSchema {
                    path: "schema".into(),
                    message: "event schema must be a JSON object".into(),
                })?;
        let event_schema = Self(schema);
        event_schema.validate()?;
        Ok(event_schema)
    }

    pub fn validate(&self) -> Result<(), EventCatalogError> {
        SchemaValidator::compile(&self.0, SchemaLimits::default())
            .map(|_| ())
            .map_err(|issues| EventCatalogError::InvalidSchema {
                path: issues
                    .first()
                    .map(|issue| issue.path.clone())
                    .unwrap_or_else(|| "schema".into()),
                message: issues
                    .first()
                    .map(|issue| issue.message.clone())
                    .unwrap_or_else(|| "event schema is invalid".into()),
            })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventDefinition {
    pub name: String,
    pub schema: EventSchema,
}

impl EventDefinition {
    pub fn new(name: impl Into<String>, schema: EventSchema) -> Self {
        Self {
            name: name.into(),
            schema,
        }
    }

    fn validate(&self, key: &str) -> Result<(), EventCatalogError> {
        Component::validate(&self.name, "event name")?;
        if self.name != key {
            return Err(EventCatalogError::NameMismatch {
                key: key.into(),
                name: self.name.clone(),
            });
        }
        self.schema.validate()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventCatalog {
    pub revision: String,
    #[serde(default)]
    pub events: BTreeMap<String, EventDefinition>,
}

impl EventCatalog {
    pub fn new(revision: impl Into<String>) -> Self {
        Self {
            revision: revision.into(),
            events: BTreeMap::new(),
        }
    }

    pub fn insert(
        &mut self,
        name: impl Into<String>,
        schema: EventSchema,
    ) -> Result<(), EventCatalogError> {
        let name = name.into();
        Component::validate(&name, "event name")?;
        if self.events.len() >= MAX_EVENT_DEFINITIONS && !self.events.contains_key(&name) {
            return Err(EventCatalogError::LimitExceeded {
                path: "events".into(),
                message: format!("event catalog supports at most {MAX_EVENT_DEFINITIONS} events"),
            });
        }
        if self.events.contains_key(&name) {
            return Err(EventCatalogError::DuplicateEvent { name });
        }
        self.events
            .insert(name.clone(), EventDefinition::new(name, schema));
        Ok(())
    }

    pub fn validate(&self) -> Result<(), EventCatalogError> {
        Component::validate(&self.revision, "event catalog revision")?;
        if self.events.len() > MAX_EVENT_DEFINITIONS {
            return Err(EventCatalogError::LimitExceeded {
                path: "events".into(),
                message: format!("event catalog supports at most {MAX_EVENT_DEFINITIONS} events"),
            });
        }
        for (name, definition) in &self.events {
            definition.validate(name)?;
        }
        Ok(())
    }

    pub fn snapshot(&self) -> Result<EventCatalogSnapshot, EventCatalogError> {
        self.validate()?;
        Ok(EventCatalogSnapshot {
            catalog: self.clone(),
            digest: self.digest(),
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "CodeWorkflowArtifact contains internally constructed fields that implement serialization."
    )]
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let value =
            canonicalize(serde_json::to_value(self).expect("event catalog is serializable"));
        serde_json::to_vec(&value).expect("canonical event catalog is serializable")
    }

    pub fn digest(&self) -> String {
        let mut hasher = Sha256::new();
        hasher.update(EVENT_CATALOG_DIGEST_PREFIX.as_bytes());
        hasher.update(self.canonical_bytes());
        format!("sha256:{}", hex::encode(hasher.finalize()))
    }

    pub fn definition(&self, event_name: &str) -> Option<&EventDefinition> {
        self.events.get(event_name)
    }

    pub fn validate_binding(&self, event_name: &str) -> Result<(), EventCatalogError> {
        if is_reserved_event(event_name) {
            return Ok(());
        }
        if self.events.contains_key(event_name) {
            Ok(())
        } else {
            Err(EventCatalogError::UnknownEvent {
                name: event_name.into(),
            })
        }
    }

    pub fn validate_payload(
        &self,
        event_name: &str,
        payload: &JsonMap,
    ) -> Result<(), EventCatalogError> {
        self.validate_binding(event_name)?;
        let Some(definition) = self.definition(event_name) else {
            return Ok(());
        };
        let issues = SchemaValidator::validate_instance(
            &definition.schema.0,
            &Value::Object(payload.clone()),
            &format!("events.{event_name}.payload"),
        );
        match issues.first() {
            Some(issue) => Err(EventCatalogError::InvalidPayload {
                event: event_name.into(),
                path: issue.path.clone(),
                message: issue.message.clone(),
            }),
            None => Ok(()),
        }
    }

    pub fn validate_document_bindings(&self, document: &WorkflowDocument) -> Vec<ValidationIssue> {
        let mut issues = Vec::new();
        for (path, name) in Self::document_event_bindings(document) {
            self.push_binding_issue(&name, path, &mut issues);
        }
        issues
    }

    pub fn document_event_bindings(document: &WorkflowDocument) -> Vec<(String, String)> {
        let mut bindings = Vec::new();
        for (index, trigger) in document.workflow.invocation_triggers.iter().enumerate() {
            if let TriggerSource::Event { name, .. } = &trigger.source {
                bindings.push((
                    format!("workflow.invocationTriggers[{index}].source.name"),
                    name.clone(),
                ));
            }
            if let Some(cancel_on) = &trigger.cancel_on {
                bindings.push((
                    format!("workflow.invocation_triggers[{index}].cancelOn.event"),
                    cancel_on.event.clone(),
                ));
            }
        }
        for (index, node) in document.nodes.iter().enumerate() {
            if node.operation == Operation::WaitEvent
                && let Some(event_name) = node.input.get("eventName").and_then(Value::as_str)
            {
                bindings.push((format!("nodes[{index}].input.eventName"), event_name.into()));
            }
            if let Some(cancel_on) = &node.cancel_on {
                bindings.push((
                    format!("nodes[{index}].cancelOn.event"),
                    cancel_on.event.clone(),
                ));
            }
        }
        bindings
    }

    fn push_binding_issue(&self, name: &str, path: String, issues: &mut Vec<ValidationIssue>) {
        if let Err(error) = self.validate_binding(name) {
            issues.push(ValidationIssue::error(
                path,
                error.code(),
                error.to_string(),
            ));
        }
    }

    pub fn classify_change(&self, next: &Self) -> Vec<EventSchemaChange> {
        let mut names = BTreeSet::new();
        names.extend(self.events.keys().cloned());
        names.extend(next.events.keys().cloned());
        names
            .into_iter()
            .map(
                |event| match (self.events.get(&event), next.events.get(&event)) {
                    (None, Some(_)) => EventSchemaChange::compatible(event),
                    (Some(_), None) => EventSchemaChange::breaking(event, "event was removed"),
                    (Some(previous), Some(current)) => {
                        classify_schema_change(event, &previous.schema.0, &current.schema.0)
                    }
                    (None, None) => unreachable!("event name set contains an absent event"),
                },
            )
            .collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventSchemaChangeClassification {
    Compatible,
    Breaking,
    Undetermined,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventSchemaChange {
    pub event: String,
    pub classification: EventSchemaChangeClassification,
    pub reasons: Vec<String>,
}

impl EventSchemaChange {
    fn compatible(event: String) -> Self {
        Self {
            event,
            classification: EventSchemaChangeClassification::Compatible,
            reasons: vec!["event was added or schema remained compatible".into()],
        }
    }

    fn breaking(event: String, reason: &str) -> Self {
        Self {
            event,
            classification: EventSchemaChangeClassification::Breaking,
            reasons: vec![reason.into()],
        }
    }

    fn undetermined(event: String, reason: &str) -> Self {
        Self {
            event,
            classification: EventSchemaChangeClassification::Undetermined,
            reasons: vec![reason.into()],
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventCatalogSnapshot {
    pub catalog: EventCatalog,
    pub digest: String,
}

impl EventCatalogSnapshot {
    pub fn from_catalog(catalog: &EventCatalog) -> Result<Self, EventCatalogError> {
        catalog.snapshot()
    }

    pub fn validate(&self) -> Result<(), EventCatalogError> {
        self.catalog.validate()?;
        let expected = self.catalog.digest();
        if self.digest != expected {
            return Err(EventCatalogError::DigestMismatch {
                expected,
                actual: self.digest.clone(),
            });
        }
        Ok(())
    }

    pub fn validate_payload(
        &self,
        event_name: &str,
        payload: &JsonMap,
    ) -> Result<(), EventCatalogError> {
        self.catalog.validate_payload(event_name, payload)
    }
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum EventCatalogError {
    #[error("invalid {label}")]
    InvalidComponent { label: String },
    #[error("event schema at {path} is invalid: <redacted>")]
    InvalidSchema { path: String, message: String },
    #[error("event catalog entry <redacted> has mismatched name {name:?}")]
    NameMismatch { key: String, name: String },
    #[error("event {name:?} is declared more than once")]
    DuplicateEvent { name: String },
    #[error("event catalog limit at {path}: <redacted>")]
    LimitExceeded { path: String, message: String },
    #[error("event {name:?} is not declared in the catalog")]
    UnknownEvent { name: String },
    #[error("payload for event {event:?} is invalid at {path}: <redacted>")]
    InvalidPayload {
        event: String,
        path: String,
        message: String,
    },
    #[error("event catalog digest mismatch: expected {expected}, got {actual}")]
    DigestMismatch { expected: String, actual: String },
}

impl EventCatalogError {
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidComponent { .. } => "invalid_event_catalog_component",
            Self::InvalidSchema { .. } => "unsupported_event_schema",
            Self::NameMismatch { .. } => "event_name_mismatch",
            Self::DuplicateEvent { .. } => "duplicate_event",
            Self::LimitExceeded { .. } => "event_catalog_limit_exceeded",
            Self::UnknownEvent { .. } => "unknown_event",
            Self::InvalidPayload { .. } => "invalid_event_payload",
            Self::DigestMismatch { .. } => "catalog_digest_mismatch",
        }
    }
}

impl From<CoreError> for EventCatalogError {
    fn from(error: CoreError) -> Self {
        Self::InvalidComponent {
            label: error.to_string(),
        }
    }
}

fn classify_schema_change(
    event: String,
    previous: &JsonMap,
    current: &JsonMap,
) -> EventSchemaChange {
    let previous = canonicalize(Value::Object(previous.clone()));
    let current = canonicalize(Value::Object(current.clone()));
    if previous == current {
        return EventSchemaChange::compatible(event);
    }
    let (Some(previous), Some(current)) = (previous.as_object(), current.as_object()) else {
        return EventSchemaChange::undetermined(
            event,
            "schema shape changed outside the supported object model",
        );
    };
    let previous_properties = previous.get("properties").and_then(Value::as_object);
    let current_properties = current.get("properties").and_then(Value::as_object);
    let previous_required = string_set(previous.get("required"));
    let current_required = string_set(current.get("required"));
    if previous.get("type") != current.get("type")
        || previous.get("enum") != current.get("enum")
        || previous_required != current_required
    {
        return EventSchemaChange::breaking(event, "type, enum, or required properties changed");
    }
    if let (Some(previous_properties), Some(current_properties)) =
        (previous_properties, current_properties)
    {
        if previous_properties
            .iter()
            .any(|(name, schema)| current_properties.get(name) != Some(schema))
        {
            return EventSchemaChange::breaking(
                event,
                "an existing property schema was narrowed or removed",
            );
        }
        let non_property_change = previous.iter().any(|(name, value)| {
            !matches!(name.as_str(), "properties" | "required") && current.get(name) != Some(value)
        });
        if !non_property_change
            && current_properties
                .keys()
                .all(|name| previous_properties.contains_key(name))
        {
            return EventSchemaChange::compatible(event);
        }
        if !non_property_change {
            return EventSchemaChange::compatible(event);
        }
    }
    EventSchemaChange::undetermined(event, "schema changed outside the compatibility rules")
}

fn string_set(value: Option<&Value>) -> BTreeSet<String> {
    value
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(ToString::to_string)
        .collect()
}

fn is_reserved_event(event_name: &str) -> bool {
    event_name.starts_with("node.") || event_name.starts_with("__flektor_")
}

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut entries = object.into_iter().collect::<Vec<_>>();
            entries.sort_by(|left, right| left.0.cmp(&right.0));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, canonicalize(value)))
                    .collect(),
            )
        }
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize).collect()),
        primitive => primitive,
    }
}

#[cfg(test)]
mod tests {
    use super::EventDefinition;
    use crate::domain::workflow::{
        EventCatalog, EventCatalogError, EventSchema, EventSchemaChangeClassification,
    };
    use serde_json::json;

    fn schema(required: &[&str]) -> EventSchema {
        let mut value = json!({
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "additionalProperties": false
        });
        if !required.is_empty() {
            value
                .as_object_mut()
                .expect("schema object")
                .insert("required".into(), json!(required));
        }
        EventSchema::new(value).expect("schema")
    }

    #[test]
    fn catalog_snapshot_is_canonical_and_digest_stable() {
        let mut first = EventCatalog::new("2026-01");
        first
            .insert("order.created", schema(&["id"]))
            .expect("event");
        let mut second = EventCatalog::new("2026-01");
        second.events.insert(
            "order.created".into(),
            EventDefinition::new(
                "order.created",
                EventSchema::new(json!({
                    "additionalProperties": false,
                    "required": ["id"],
                    "properties": {"id": {"type": "string"}},
                    "type": "object"
                }))
                .expect("schema"),
            ),
        );

        let first_snapshot = first.snapshot().expect("snapshot");
        let second_snapshot = second.snapshot().expect("snapshot");

        assert_eq!(first.canonical_bytes(), second.canonical_bytes());
        assert_eq!(first_snapshot.digest, second_snapshot.digest);
        assert!(first_snapshot.validate().is_ok());
    }

    #[test]
    fn invalid_payload_is_rejected_before_delivery() {
        let mut catalog = EventCatalog::new("1");
        catalog
            .insert("order.created", schema(&["id"]))
            .expect("event");

        let result = catalog.validate_payload("order.created", &serde_json::Map::new());

        assert!(matches!(
            result,
            Err(EventCatalogError::InvalidPayload { .. })
        ));
    }

    #[test]
    fn reserved_lifecycle_events_do_not_require_an_application_schema() {
        let catalog = EventCatalog::new("1");

        assert!(catalog.validate_binding("node.start.succeeded").is_ok());
    }

    #[test]
    fn schema_changes_are_classified_conservatively() {
        let mut previous = EventCatalog::new("1");
        previous
            .insert("order.created", schema(&[]))
            .expect("event");
        let mut compatible = previous.clone();
        compatible
            .events
            .get_mut("order.created")
            .expect("event")
            .schema = EventSchema::new(json!({
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "optional": {"type": "boolean"}
            },
            "additionalProperties": false
        }))
        .expect("schema");
        let mut breaking = previous.clone();
        breaking
            .events
            .get_mut("order.created")
            .expect("event")
            .schema = schema(&["id"]);

        assert_eq!(
            previous.classify_change(&compatible)[0].classification,
            EventSchemaChangeClassification::Compatible
        );
        assert_eq!(
            previous.classify_change(&breaking)[0].classification,
            EventSchemaChangeClassification::Breaking
        );
    }
}
