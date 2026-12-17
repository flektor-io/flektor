use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::HashSet;

pub const SINK_EVENT_EXECUTION_SUMMARY: &str = "execution.summary";
pub const SINK_EVENT_NODE_COMPLETED: &str = "node.completed";
pub const SINK_EVENT_NODE_FAILED: &str = "node.failed";

pub fn supported_sink_event_types() -> Vec<&'static str> {
    vec![
        SINK_EVENT_EXECUTION_SUMMARY,
        SINK_EVENT_NODE_COMPLETED,
        SINK_EVENT_NODE_FAILED,
    ]
}

pub fn is_supported_sink_event_type(event_type: &str) -> bool {
    supported_sink_event_types().contains(&event_type)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SinkConnector {
    pub connector_kind: String,
    pub label: String,
    pub description: String,
    pub config_schema: Value,
    pub capabilities: Vec<String>,
}

pub fn all_sink_connectors() -> Vec<SinkConnector> {
    vec![
        SinkConnector {
            connector_kind: "webhook".into(),
            label: "Webhook".into(),
            description: "Publica eventos de ejecución como POST JSON a un endpoint HTTP".into(),
            capabilities: vec![
                "supports_headers".into(),
                "supports_timeout_ms".into(),
                "supports_test".into(),
                "supports_partition_key".into(),
            ],
            config_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["url"],
                "properties": {
                    "url": {
                        "type": "string",
                        "format": "uri",
                        "description": "Endpoint HTTP/HTTPS que recibirá el POST JSON."
                    },
                    "headers": {
                        "type": "object",
                        "additionalProperties": {"type": "string"},
                        "description": "Headers estáticos no sensibles. Usar referencias a secrets para credenciales."
                    },
                    "timeoutMs": {
                        "type": "integer",
                        "minimum": 100,
                        "maximum": 30000,
                        "description": "Timeout por entrega en milisegundos."
                    }
                }
            }),
        },
        SinkConnector {
            connector_kind: "kafka".into(),
            label: "Kafka".into(),
            description:
                "Publica eventos de ejecución a un topic Kafka reutilizando los brokers configurados."
                    .into(),
            capabilities: vec![
                "supports_batch".into(),
                "supports_partition_key".into(),
                "supports_test".into(),
            ],
            config_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["topic"],
                "properties": {
                    "topic": {"type": "string", "description": "Topic Kafka destino."}
                }
            }),
        },
        SinkConnector {
            connector_kind: "eventbridge".into(),
            label: "EventBridge".into(),
            description: "Publica eventos de ejecución en AWS EventBridge (PutEvents).".into(),
            capabilities: vec![
                "supports_partition_key".into(),
                "supports_test".into(),
            ],
            config_schema: json!({
                "type": "object",
                "additionalProperties": false,
                "required": ["eventBusName", "source", "detailType"],
                "properties": {
                    "eventBusName": {"type": "string", "minLength": 1},
                    "source": {"type": "string", "minLength": 1},
                    "detailType": {"type": "string", "minLength": 1},
                    "region": {"type": "string"}
                }
            }),
        },
    ]
}

pub fn is_sink_connector_kind(kind: &str) -> bool {
    all_sink_connectors()
        .iter()
        .any(|connector| connector.connector_kind == kind)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SinkPayloadOptions {
    #[serde(default)]
    pub include_input: bool,
    #[serde(default)]
    pub include_output: bool,
    #[serde(default)]
    pub include_timeline: bool,
    #[serde(default)]
    pub include_metrics: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Binding {
    #[serde(default)]
    pub active: bool,
    #[serde(default)]
    pub event_types: Vec<String>,
    #[serde(default)]
    pub workflow_ids: Vec<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub partition_key: Option<String>,
    #[serde(default)]
    pub payload: SinkPayloadOptions,
}

pub fn matches(binding: &Binding, event_type: &str, workflow_id: &str, tags: &[String]) -> bool {
    if !binding.active {
        return false;
    }
    if !binding.event_types.is_empty()
        && !binding.event_types.iter().any(|value| value == event_type)
    {
        return false;
    }
    if !binding.workflow_ids.is_empty()
        && !binding
            .workflow_ids
            .iter()
            .any(|value| value == workflow_id)
    {
        return false;
    }
    binding.tags.is_empty()
        || tags
            .iter()
            .any(|tag| binding.tags.iter().any(|value| value == tag))
}

pub fn payload(event: &Value, fields: &[String]) -> Value {
    let Some(object) = event.as_object() else {
        return Value::Object(Map::new());
    };
    if fields.is_empty() {
        return event.clone();
    }
    Value::Object(
        fields
            .iter()
            .filter_map(|field| {
                object
                    .get(field)
                    .map(|value| (field.clone(), value.clone()))
            })
            .collect(),
    )
}

pub fn normalize_string_slice(items: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    items
        .iter()
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .filter(|item| seen.insert(item.clone()))
        .collect()
}

pub fn is_retryable_delivery_status(http_status: Option<u16>) -> bool {
    match http_status {
        None => true,
        Some(status) => status == 408 || status == 429 || (500..600).contains(&status),
    }
}

#[cfg(test)]
mod tests {
    use crate::sinks::{
        Binding, SINK_EVENT_EXECUTION_SUMMARY, SINK_EVENT_NODE_FAILED, SinkPayloadOptions,
        all_sink_connectors, is_retryable_delivery_status, is_sink_connector_kind,
        is_supported_sink_event_type, matches, normalize_string_slice,
    };

    fn binding(tags: &[&str]) -> Binding {
        Binding {
            active: true,
            event_types: vec![SINK_EVENT_EXECUTION_SUMMARY.into()],
            workflow_ids: vec![],
            tags: tags.iter().map(ToString::to_string).collect(),
            partition_key: None,
            payload: SinkPayloadOptions::default(),
        }
    }

    #[test]
    fn catalog_matches_go_connectors() {
        let kinds: Vec<String> = all_sink_connectors()
            .into_iter()
            .map(|c| c.connector_kind)
            .collect();
        assert_eq!(kinds, ["webhook", "kafka", "eventbridge"]);
        assert!(is_sink_connector_kind("webhook"));
        assert!(!is_sink_connector_kind("smtp"));
    }

    #[test]
    fn supported_event_types() {
        assert!(is_supported_sink_event_type("execution.summary"));
        assert!(is_supported_sink_event_type("node.failed"));
        assert!(!is_supported_sink_event_type("workflow.started"));
    }

    #[test]
    fn binding_tag_semantics_is_any() {
        let with_tags = binding(&["billing", "risk"]);
        assert!(matches(
            &with_tags,
            SINK_EVENT_EXECUTION_SUMMARY,
            "wf-1",
            &["risk".into()]
        ));
        assert!(!matches(
            &with_tags,
            SINK_EVENT_EXECUTION_SUMMARY,
            "wf-1",
            &["other".into()]
        ));
        assert!(matches(
            &binding(&[]),
            SINK_EVENT_EXECUTION_SUMMARY,
            "wf-1",
            &[]
        ));
    }

    #[test]
    fn inactive_or_wrong_event_type_never_matches() {
        let mut inactive = binding(&[]);
        inactive.active = false;
        assert!(!matches(&inactive, SINK_EVENT_EXECUTION_SUMMARY, "wf", &[]));
        assert!(!matches(&binding(&[]), SINK_EVENT_NODE_FAILED, "wf", &[]));
    }

    #[test]
    fn normalize_deduplicates_and_trims() {
        let raw = vec![
            " a ".to_string(),
            String::new(),
            "b".to_string(),
            "a".to_string(),
        ];
        assert_eq!(normalize_string_slice(&raw), ["a", "b"]);
    }

    #[test]
    fn retryable_delivery_classification() {
        assert!(is_retryable_delivery_status(None));
        assert!(is_retryable_delivery_status(Some(503)));
        assert!(is_retryable_delivery_status(Some(429)));
        assert!(!is_retryable_delivery_status(Some(400)));
        assert!(!is_retryable_delivery_status(Some(200)));
    }
}
