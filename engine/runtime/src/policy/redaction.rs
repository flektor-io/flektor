use crate::domain::workflow::WorkflowDocument;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashSet};
use std::mem::take as MemTake;
use std::sync::{Arc, OnceLock};

pub fn definition_map(document: &WorkflowDocument) -> Map<String, Value> {
    serde_json::to_value(document)
        .ok()
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default()
}

pub fn default_definition_map() -> Arc<Map<String, Value>> {
    static PLAN: OnceLock<Arc<Map<String, Value>>> = OnceLock::new();
    Arc::clone(PLAN.get_or_init(|| Arc::new(definition_map(&WorkflowDocument::default()))))
}

pub fn redaction_map_for_document(document: &WorkflowDocument) -> Arc<Map<String, Value>> {
    Arc::new(definition_map(document))
}

#[derive(Clone, Debug)]
pub(crate) struct RedactionPlan {
    field_names: HashSet<String>,
    paths: Vec<SensitivePath>,
}

impl RedactionPlan {
    pub(crate) fn for_definition(definition: &Map<String, Value>) -> Self {
        Self {
            field_names: sensitive_field_names(definition)
                .into_iter()
                .map(|name| name.trim().to_ascii_lowercase())
                .filter(|name| !name.is_empty())
                .collect(),
            paths: sensitive_paths(definition)
                .into_iter()
                .map(SensitivePath)
                .collect(),
        }
    }

    pub(crate) fn for_document(document: &WorkflowDocument) -> Self {
        Self::for_definition(&definition_map(document))
    }

    /// The plan of a definition that declares no sensitive data, compiled once per process.
    pub(crate) fn shared_default() -> Arc<Self> {
        static PLAN: OnceLock<Arc<RedactionPlan>> = OnceLock::new();
        Arc::clone(
            PLAN.get_or_init(|| Arc::new(Self::for_definition(default_definition_map().as_ref()))),
        )
    }

    /// The sensitive names and paths of the definition, for a sink that runs outside the engine.
    pub(crate) fn log_policy(&self) -> Value {
        let mut field_names = self.field_names.iter().collect::<Vec<_>>();
        field_names.sort_unstable();
        json!({
            "redactedFields": field_names,
            "redactedPaths": self.paths.iter().map(|path| &path.0).collect::<Vec<_>>(),
        })
    }

    pub(crate) fn redact_cow<'value>(&self, value: &'value Value) -> Cow<'value, Value> {
        if self.field_names.is_empty() && self.paths.is_empty() {
            return Cow::Borrowed(value);
        }
        if !self.has_sensitive_field(value) && !self.paths.iter().any(|path| path.exists_in(value))
        {
            return Cow::Borrowed(value);
        }
        Cow::Owned(
            self.paths
                .iter()
                .fold(self.redact_fields(value), |redacted, path| {
                    path.redact(redacted)
                }),
        )
    }

    pub(crate) fn redact(&self, value: &Value) -> Value {
        self.redact_cow(value).into_owned()
    }

    fn redact_fields(&self, value: &Value) -> Value {
        match value {
            Value::Object(object) => {
                let mut out = Map::with_capacity(object.len());
                for (key, child) in object {
                    if self.is_sensitive_key(key) {
                        out.insert(key.clone(), Value::String(REDACTED_VALUE.into()));
                    } else {
                        out.insert(key.clone(), self.redact_fields(child));
                    }
                }
                Value::Object(out)
            }
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| self.redact_fields(item)).collect())
            }
            other => other.clone(),
        }
    }

    fn is_sensitive_key(&self, key: &str) -> bool {
        self.field_names.contains(key)
            || (key.bytes().any(|byte| byte.is_ascii_uppercase())
                && self
                    .field_names
                    .iter()
                    .any(|candidate| key.eq_ignore_ascii_case(candidate)))
    }

    fn has_sensitive_field(&self, value: &Value) -> bool {
        match value {
            Value::Object(object) => object
                .iter()
                .any(|(key, child)| self.is_sensitive_key(key) || self.has_sensitive_field(child)),
            Value::Array(items) => items.iter().any(|item| self.has_sensitive_field(item)),
            _ => false,
        }
    }
}

/// A dotted path from `sensitive_data`. Object keys match without regard to ASCII case.
#[derive(Clone, Debug)]
struct SensitivePath(String);

impl SensitivePath {
    fn exists_in(&self, value: &Value) -> bool {
        let mut current = value;
        for segment in self.0.split('.') {
            let child = match current {
                Value::Object(object) => object
                    .iter()
                    .find(|(key, _)| key.eq_ignore_ascii_case(segment))
                    .map(|(_, child)| child),
                Value::Array(items) => segment
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| items.get(index)),
                _ => None,
            };
            let Some(child) = child else {
                return false;
            };
            current = child;
        }
        true
    }

    fn redact(&self, value: Value) -> Value {
        let segments: Vec<&str> = self.0.split('.').collect();
        Self::redact_segments(value, &segments)
    }

    fn redact_segments(value: Value, segments: &[&str]) -> Value {
        let Some((segment, rest)) = segments.split_first() else {
            return value;
        };
        match value {
            Value::Object(mut object) => {
                let matched_key = if object.contains_key(*segment) {
                    Some((*segment).to_string())
                } else {
                    object
                        .keys()
                        .find(|key| key.eq_ignore_ascii_case(segment))
                        .cloned()
                };
                if let Some(key) = matched_key {
                    if rest.is_empty() {
                        object.insert(key, Value::String(REDACTED_VALUE.into()));
                    } else if let Some(child) = object.remove(&key) {
                        object.insert(key, Self::redact_segments(child, rest));
                    }
                }
                Value::Object(object)
            }
            Value::Array(mut items) => {
                if let Some(item) = segment
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| items.get_mut(index))
                {
                    *item = if rest.is_empty() {
                        Value::String(REDACTED_VALUE.into())
                    } else {
                        Self::redact_segments(MemTake(item), rest)
                    };
                }
                Value::Array(items)
            }
            other => other,
        }
    }
}

/// Field names that a definition marks as sensitive, in lowercase and without duplicates.
struct SensitiveFieldNames(BTreeSet<String>);

impl SensitiveFieldNames {
    fn with_defaults() -> Self {
        Self(
            DEFAULT_SENSITIVE_FIELD_NAMES
                .iter()
                .map(ToString::to_string)
                .collect(),
        )
    }

    fn insert(&mut self, name: &str) {
        self.0.insert(name.trim().to_ascii_lowercase());
    }

    fn collect_secret_references(&mut self, object: &Map<String, Value>) {
        for (key, child) in object {
            if child
                .as_str()
                .is_some_and(|reference| reference.trim().starts_with("@secret"))
            {
                self.insert(key);
            }
            self.collect_nested_secret_references(child);
        }
    }

    fn collect_nested_secret_references(&mut self, value: &Value) {
        match value {
            Value::Object(object) => self.collect_secret_references(object),
            Value::Array(items) => {
                for child in items {
                    self.collect_nested_secret_references(child);
                }
            }
            _ => {}
        }
    }

    fn collect_human_task_fields(&mut self, definition: &Map<String, Value>) {
        let Some(nodes) = definition.get("nodes").and_then(Value::as_array) else {
            return;
        };
        for node in nodes {
            if node.get("type").and_then(Value::as_str) != Some("human_task") {
                continue;
            }
            let Some(form) = node
                .get("input")
                .and_then(|input| input.get("form"))
                .and_then(Value::as_array)
            else {
                continue;
            };
            for field in form {
                if field.get("redacted").and_then(Value::as_bool) != Some(true) {
                    continue;
                }
                if let Some(name) = field.get("name").and_then(Value::as_str)
                    && !name.trim().is_empty()
                {
                    self.insert(name);
                }
            }
        }
    }
}

pub const REDACTED_VALUE: &str = "••••";

const DEFAULT_SENSITIVE_FIELD_NAMES: &[&str] = &[
    "authorization",
    "access_token",
    "refresh_token",
    "token",
    "id_token",
    "client_secret",
    "secret",
    "password",
    "api_key",
    "x-api-key",
    "messages",
    "prompt",
    "completion",
];

pub fn default_sensitive_field_names() -> Vec<String> {
    DEFAULT_SENSITIVE_FIELD_NAMES
        .iter()
        .map(ToString::to_string)
        .collect()
}

/// Entries of `workflow.sensitive_data`, trimmed. An entry with a dot is a path.
fn declared_sensitive_data(definition: &Map<String, Value>) -> impl Iterator<Item = &str> {
    definition
        .get("workflow")
        .and_then(|workflow| workflow.get("sensitive_data"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
}

pub fn sensitive_field_names(definition: &Map<String, Value>) -> Vec<String> {
    let mut names = SensitiveFieldNames::with_defaults();
    for name in declared_sensitive_data(definition).filter(|name| !name.is_empty()) {
        names.insert(name);
    }
    names.collect_secret_references(definition);
    names.collect_human_task_fields(definition);
    names.0.into_iter().collect()
}

pub fn sensitive_paths(definition: &Map<String, Value>) -> Vec<String> {
    declared_sensitive_data(definition)
        .filter(|entry| entry.contains('.'))
        .map(str::to_owned)
        .collect()
}

pub fn redact_for_log(value: &Value, definition: &Map<String, Value>) -> Value {
    RedactionPlan::for_definition(definition).redact(value)
}

pub fn redact_for_api(value: &Value, definition: &Map<String, Value>) -> Value {
    redact_for_log(value, definition)
}

pub fn redact_for_persistence(value: &Value, definition: &Map<String, Value>) -> Value {
    redact_for_log(value, definition)
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Policy {
    #[serde(default)]
    pub redact: bool,
    #[serde(default)]
    pub redact_fields: Vec<String>,
    #[serde(default)]
    pub replacement: Option<String>,
}

impl Policy {
    fn redact_at(&self, value: &Value, path: &str) -> Value {
        match value {
            Value::Object(object) => {
                let mut result = Map::new();
                for (key, child) in object {
                    let child_path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    let child = if self.redact && self.matches_field(key, &child_path) {
                        Value::String(self.replacement_text().to_owned())
                    } else {
                        self.redact_at(child, &child_path)
                    };
                    result.insert(key.clone(), child);
                }
                Value::Object(result)
            }
            Value::Array(items) => Value::Array(
                items
                    .iter()
                    .map(|item| self.redact_at(item, path))
                    .collect(),
            ),
            other => other.clone(),
        }
    }

    fn matches_field(&self, key: &str, path: &str) -> bool {
        self.redact_fields.iter().any(|candidate| {
            let candidate = candidate.trim();
            candidate == key
                || candidate == path
                || (candidate.ends_with(".*") && path.starts_with(candidate.trim_end_matches(".*")))
        })
    }

    fn replacement_text(&self) -> &str {
        self.replacement.as_deref().unwrap_or(REDACTED_VALUE)
    }
}

pub fn redact_json(value: &Value, policy: &Policy) -> Value {
    policy.redact_at(value, "")
}

#[cfg(test)]
mod tests {
    use crate::policy::redaction::{
        Map, Policy, REDACTED_VALUE, RedactionPlan, Value, default_sensitive_field_names,
        redact_for_log, redact_for_persistence, redact_json, sensitive_field_names,
    };
    use serde_json::json;
    use std::borrow::Cow as BorrowCow;
    use std::ptr::eq as PtrEq;

    fn map(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(value) => value,
            _ => Map::new(),
        }
    }

    #[test]
    fn defaults_cover_credential_field_names() {
        let names = sensitive_field_names(&Map::new());
        for expected in [
            "authorization",
            "password",
            "api_key",
            "x-api-key",
            "messages",
            "prompt",
            "completion",
        ] {
            assert!(names.contains(&expected.to_string()), "{expected}");
        }
    }

    #[test]
    fn human_task_redacted_fields_join_the_sensitive_set() {
        let definition = map(json!({
            "workflow": {"id": "test"},
            "nodes": [{
                "name": "Approve",
                "type": "human_task",
                "input": {
                    "taskId": "approve",
                    "title": "Aprobar",
                    "form": [
                        {"name": "approved", "type": "boolean"},
                        {"name": "iban", "type": "string", "redacted": true}
                    ]
                }
            }]
        }));
        let names = sensitive_field_names(&definition);
        assert!(names.contains(&"iban".to_string()));
        assert!(!names.contains(&"approved".to_string()));

        let redacted = redact_for_persistence(
            &json!({"approved": true, "iban": "ES9121000418450200051332"}),
            &definition,
        );
        assert_eq!(redacted["approved"], json!(true));
        assert_eq!(redacted["iban"], json!(REDACTED_VALUE));
    }

    #[test]
    fn secret_references_mark_their_keys_as_sensitive() {
        let definition = map(json!({
            "workflow": {"id": "test"},
            "nodes": [{
                "name": "Call",
                "type": "FLEKTOR.HTTP:REQUEST",
                "input": {"headers": {"X-Custom-Auth": "@secret.apiKey"}}
            }]
        }));
        let names = sensitive_field_names(&definition);
        assert!(names.contains(&"x-custom-auth".to_string()));
    }

    #[test]
    fn log_redaction_applies_names_and_paths_case_insensitively() {
        let definition = map(json!({
            "workflow": {
                "id": "test",
                "sensitive_data": ["customer.document", "cardNumber"]
            }
        }));
        let value = json!({
            "Authorization": "Bearer abc",
            "cardnumber": "4111",
            "customer": {"Document": "12345678", "name": "Ana"}
        });
        let redacted = redact_for_log(&value, &definition);
        assert_eq!(redacted["Authorization"], json!(REDACTED_VALUE));
        assert_eq!(redacted["cardnumber"], json!(REDACTED_VALUE));
        assert_eq!(redacted["customer"]["Document"], json!(REDACTED_VALUE));
        assert_eq!(redacted["customer"]["name"], json!("Ana"));
    }

    #[test]
    fn sensitive_paths_redact_values_inside_arrays() {
        let definition = map(json!({
            "workflow": {
                "id": "test",
                "sensitive_data": ["nodes.fetch.input.headers.0.private", "nodes.fetch.output.tokens.1"]
            }
        }));
        let value = json!({
            "nodes": {
                "fetch": {
                    "input": {"headers": [{"private": "input-secret"}]},
                    "output": {"tokens": ["visible", "output-secret"]}
                }
            }
        });

        let redacted = redact_for_persistence(&value, &definition);

        assert_eq!(
            redacted["nodes"]["fetch"]["input"]["headers"][0]["private"],
            json!(REDACTED_VALUE)
        );
        assert_eq!(
            redacted["nodes"]["fetch"]["output"]["tokens"][1],
            json!(REDACTED_VALUE)
        );
    }

    #[test]
    fn compiled_plan_matches_the_existing_persistence_policy() {
        // Arrange
        let definition = map(json!({
            "workflow": {
                "id": "test",
                "sensitive_data": ["customer.ssn", "cardNumber"]
            }
        }));
        let value = json!({
            "customer": {"ssn": "12345678", "name": "Ana"},
            "cardnumber": "4111",
            "visible": "ok"
        });
        let plan = RedactionPlan::for_definition(&definition);

        // Act
        let compiled = plan.redact(&value);
        let existing = redact_for_persistence(&value, &definition);

        // Assert
        assert_eq!(compiled, existing);
    }

    #[test]
    fn redaction_plan_borrows_values_when_no_rule_matches() {
        let value = json!({"safe": {"name": "Ada"}});
        let plan = RedactionPlan::for_definition(&Map::new());

        let redacted = plan.redact_cow(&value);

        assert!(matches!(redacted, BorrowCow::Borrowed(borrowed) if PtrEq(borrowed, &value)));
    }

    #[test]
    fn persistence_redaction_is_unconditional() {
        let definition = map(json!({
            "workflow": {"id": "test"}
        }));
        let value = json!({
            "secret": "s",
            "messages": [{"role": "user", "content": "private prompt"}],
            "prompt": "private prompt",
            "completion": "private completion"
        });
        assert_eq!(
            redact_for_persistence(&value, &definition)["secret"],
            json!(REDACTED_VALUE)
        );
        let redacted = redact_for_persistence(&value, &definition);
        assert_eq!(redacted["messages"], json!(REDACTED_VALUE));
        assert_eq!(redacted["prompt"], json!(REDACTED_VALUE));
        assert_eq!(redacted["completion"], json!(REDACTED_VALUE));
    }

    #[test]
    fn renamed_secret_key_canary_is_redacted_in_all_persisted_shapes() {
        let canary = "renamed-secret-canary";
        let definition = map(json!({
            "workflow": {
                "id": "test",
                "sensitive_data": ["renamed"]
            }
        }));
        let values = [
            json!({"result": {"renamed": canary}}),
            json!({"error": {"renamed": canary}}),
            json!({"event": {"renamed": canary}}),
            json!({"headers": {"renamed": canary}}),
            json!({"rows": [{"renamed": canary}], "columns": ["renamed"]}),
        ];
        for value in values {
            let encoded = serde_json::to_string(&redact_for_persistence(&value, &definition))
                .expect("redacted value is serializable");
            assert!(!encoded.contains(canary), "secret survived in {encoded}");
        }
    }

    #[test]
    fn go_fixture_sensitive_pipeline() {
        let definition: Map<String, Value> = serde_json::json!({
            "workflow": {"sensitive_data": ["customer.ssn"]},
            "nodes": [{
                "type": "human_task",
                "input": {"form": [{"name": "note", "redacted": true}]}
            }]
        })
        .as_object()
        .cloned()
        .expect("json object");
        let names = sensitive_field_names(&definition);
        assert!(!names.is_empty());
    }

    #[test]
    fn generic_policy_applies_fields() {
        let policy = Policy {
            redact: true,
            redact_fields: vec!["user.ssn".into()],
            replacement: None,
        };
        let value = json!({"user": {"ssn": "123", "name": "Ana"}});
        let redacted = redact_json(&value, &policy);
        assert_eq!(redacted["user"]["ssn"], json!(REDACTED_VALUE));
        assert_eq!(redacted["user"]["name"], json!("Ana"));
    }

    mod properties {
        use crate::contracts::ports::{SecretScope, SecretString};
        use crate::policy::redaction::tests::map;
        use crate::policy::redaction::tests::{
            REDACTED_VALUE, RedactionPlan, default_sensitive_field_names, redact_for_log,
        };
        use proptest::collection::{btree_map, vec};
        use proptest::prelude::{
            Just, Strategy, any, prop_assert, prop_assert_eq, prop_oneof, proptest,
        };
        use proptest::test_runner::TestCaseError;
        use serde_json::Value;
        use serde_json::json;
        use std::collections::{HashMap, HashSet};

        fn json_tree() -> impl Strategy<Value = Value> {
            let leaf = prop_oneof![
                Just(Value::Null),
                any::<bool>().prop_map(Value::Bool),
                any::<i32>().prop_map(|n| Value::Number(n.into())),
                "[a-z ]{0,12}".prop_map(Value::String),
            ];
            leaf.prop_recursive(4, 32, 4, |inner| {
                prop_oneof![
                    vec(inner.clone(), 0..4).prop_map(Value::Array),
                    btree_map(key(), inner, 0..4)
                        .prop_map(|entries| Value::Object(entries.into_iter().collect())),
                ]
            })
        }

        fn key() -> impl Strategy<Value = String> {
            prop_oneof![
                Just("token".to_string()),
                Just("Token".to_string()),
                Just("TOKEN".to_string()),
                Just("password".to_string()),
                Just("Api_Key".to_string()),
                Just("plain".to_string()),
                Just("nested".to_string()),
            ]
        }

        fn arbitrary_key() -> impl Strategy<Value = String> {
            "[a-zA-Z_][a-zA-Z0-9_]{0,14}"
        }

        fn tree_hiding(secret: &'static str) -> impl Strategy<Value = Value> {
            let leaf = prop_oneof![
                Just(Value::Null),
                any::<i32>().prop_map(|n| Value::Number(n.into())),
                "[a-z ]{0,8}".prop_map(Value::String),
                Just(Value::String(secret.to_string())),
                "[a-z]{0,6}".prop_map(move |prefix| Value::String(format!("{prefix}{secret}/x"))),
            ];
            leaf.prop_recursive(4, 32, 4, |inner| {
                prop_oneof![
                    vec(inner.clone(), 0..4).prop_map(Value::Array),
                    btree_map(arbitrary_key(), inner, 1..4)
                        .prop_map(|entries| Value::Object(entries.into_iter().collect())),
                ]
            })
        }

        proptest! {
            #[test]
            fn a_scoped_secret_never_survives_under_an_arbitrary_key(
                value in tree_hiding("s3cr3t-canary-value")
            ) {
                let scope = SecretScope::new(HashMap::from([(
                    "API_KEY".to_string(),
                    SecretString::new("s3cr3t-canary-value"),
                )]))
                .with_redaction_id("API_KEY", "sha256:deadbeef");

                let redacted = scope.redact_value(&value);
                let encoded = serde_json::to_string(&redacted)
                    .expect("el valor redactado es serializable");
                prop_assert!(!encoded.contains("s3cr3t-canary-value"));

                prop_assert_eq!(scope.redact_value(&redacted), redacted);
            }
        }

        fn assert_no_sensitive_value_survives(
            value: &Value,
            lookup: &HashSet<String>,
        ) -> Result<(), TestCaseError> {
            match value {
                Value::Object(object) => {
                    for (name, child) in object {
                        if lookup.contains(&name.to_ascii_lowercase()) {
                            prop_assert_eq!(
                                child,
                                &Value::String(REDACTED_VALUE.into()),
                                "sensitive field {} was not redacted",
                                name
                            );
                        } else {
                            assert_no_sensitive_value_survives(child, lookup)?;
                        }
                    }
                }
                Value::Array(items) => {
                    for item in items {
                        assert_no_sensitive_value_survives(item, lookup)?;
                    }
                }
                _ => {}
            }
            Ok(())
        }

        fn default_lookup() -> HashSet<String> {
            default_sensitive_field_names().into_iter().collect()
        }

        proptest! {
            #[test]
            fn redacting_twice_equals_redacting_once(value in json_tree()) {
                let plan = RedactionPlan::shared_default();
                let once = plan.redact_fields(&value);
                let twice = plan.redact_fields(&once);
                prop_assert_eq!(once, twice);
            }

            #[test]
            fn no_value_under_a_sensitive_key_survives(value in json_tree()) {
                let lookup = default_lookup();
                let redacted = RedactionPlan::shared_default().redact_fields(&value);
                assert_no_sensitive_value_survives(&redacted, &lookup)?;
            }

            #[test]
            fn the_shape_of_the_document_is_preserved(value in json_tree()) {
                fn same_shape(left: &Value, right: &Value) -> bool {
                    match (left, right) {
                        (Value::Object(a), Value::Object(b)) => {
                            a.len() == b.len()
                                && a.keys().zip(b.keys()).all(|(x, y)| x == y)
                                && a.values().zip(b.values()).all(|(x, y)| same_shape(x, y))
                        }
                        (Value::Array(a), Value::Array(b)) => {
                            a.len() == b.len()
                                && a.iter().zip(b.iter()).all(|(x, y)| same_shape(x, y))
                        }
                        _ => true,
                    }
                }
                let redacted = RedactionPlan::shared_default().redact_fields(&value);
                prop_assert!(same_shape(&value, &redacted));
            }

            #[test]
            fn the_full_policy_is_idempotent_too(value in json_tree()) {
                let definition = map(json!({
                    "workflow": {"sensitive_data": ["plain"]},
                    "nodes": [{"name": "a", "input": {"nested": "@secret.k"}}],
                }));
                let once = redact_for_log(&value, &definition);
                let twice = redact_for_log(&once, &definition);
                prop_assert_eq!(once, twice);
            }
        }
    }
}
