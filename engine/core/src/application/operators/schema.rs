use crate::domain::utils::JsonMap;
use crate::domain::workflow::{MAX_TIMER_MS, NodeStatus};
use crate::plan::control_flow::types::{
    DEFAULT_CONCURRENCY, DEFAULT_ITEM_BINDING, MAX_FOR_EACH_CONCURRENCY,
};
use serde_json::{Value, json};

pub struct OperatorSchemaBuilder;

pub fn task_rules(terminal: bool) -> JsonMap {
    OperatorSchemaBuilder::task_rules(terminal)
}

impl OperatorSchemaBuilder {
    pub fn assert_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "condition": {"type": "object", "minProperties": 1},
                "message": {"type": "string"},
                "details": {"type": "object"},
                "code": {"type": "string", "pattern": "^FLEKTOR\\.ASSERT\\.[A-Z0-9_]+$"}
            },
            "required": ["condition"]
        }))
    }

    pub fn patch_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "target": {},
                "patch": {},
                "mode": {"type": "string", "enum": ["json_patch", "merge_patch"]}
            },
            "required": ["target", "patch"]
        }))
    }

    pub fn match_schema() -> JsonMap {
        Self::control_schema(
            [
                ("selector", json!({})),
                (
                    "cases",
                    json!({
                        "type": "array",
                        "minItems": 1,
                        "items": {
                            "type": "object",
                            "additionalProperties": false,
                            "properties": {
                                "id": {"type":"string","minLength":1},
                                "when": {},
                                "equals": {},
                                "branch": {"type":"string","minLength":1}
                            },
                            "required": ["id", "branch"]
                        }
                    }),
                ),
                (
                    "default",
                    json!({
                        "type":"object",
                        "additionalProperties":false,
                        "properties":{"id":{"type":"string","minLength":1},"branch":{"type":"string","minLength":1}},
                        "required":["id","branch"]
                    }),
                ),
            ],
            &["cases"],
        )
    }

    pub fn batch_schema() -> JsonMap {
        Self::control_schema(
            [
                ("items", json!({"type":"array"})),
                (
                    "batchSize",
                    json!({"type":"integer","minimum":1,"maximum":10000}),
                ),
                (
                    "maxConcurrency",
                    json!({"type":"integer","minimum":1,"maximum":MAX_FOR_EACH_CONCURRENCY,"default":DEFAULT_CONCURRENCY}),
                ),
                (
                    "failurePolicy",
                    json!({"type":"string","enum":["fail_fast","collect"]}),
                ),
                (
                    "aggregation",
                    json!({"type":"string","enum":["ordered_results","none"]}),
                ),
                ("body", json!({"type":"array"})),
            ],
            &["items", "batchSize", "body"],
        )
    }

    pub fn wait_callback_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type":"object",
            "properties": {
                "timeoutMs": {"type":"integer","minimum":1,"maximum":MAX_TIMER_MS}
            },
            "required":["timeoutMs"]
        }))
    }

    pub fn publish_event_schema() -> JsonMap {
        Self::control_schema(
            [
                ("destination", json!({"type":"string","minLength":1})),
                ("type", json!({"type":"string","minLength":1})),
                ("key", json!({})),
                ("payload", json!({})),
                (
                    "headers",
                    json!({"type":"object","additionalProperties":{"type":"string"}}),
                ),
                ("idempotency", json!({"type":"string","enum":["auto"]})),
            ],
            &["destination", "type", "payload"],
        )
    }

    pub fn object_schema(additional: bool) -> JsonMap {
        let mut schema = JsonMap::new();
        schema.insert("type".into(), Value::String("object".into()));
        schema.insert("additionalProperties".into(), Value::Bool(additional));
        schema
    }

    pub fn task_rules(terminal: bool) -> JsonMap {
        let role = if terminal { "terminal" } else { "task" };
        let mut outputs = JsonMap::new();
        outputs.insert(NodeStatus::Succeeded.as_str().into(), json!({"max": 50}));
        if !terminal {
            outputs.insert(NodeStatus::Failed.as_str().into(), json!({"max": 50}));
        }
        let mut handles = JsonMap::new();
        handles.insert(NodeStatus::Succeeded.as_str().into(), json!({"max": 50}));
        if !terminal {
            handles.insert(NodeStatus::Failed.as_str().into(), json!({"max": 50}));
        }
        let mut rules = JsonMap::new();
        rules.insert("role".into(), Value::String(role.into()));
        rules.insert("inputs".into(), json!({"min": 1, "max": 50}));
        rules.insert("outputs".into(), Value::Object(outputs));
        rules.insert("allowedSources".into(), json!(["*"]));
        rules.insert("allowedTargets".into(), json!(["*"]));
        rules.insert("allowedEdgeKinds".into(), json!(["trigger"]));
        rules.insert("canBeStart".into(), Value::Bool(false));
        rules.insert("canBeTerminal".into(), Value::Bool(terminal));
        rules.insert("handles".into(), Value::Object(handles));
        rules
    }

    pub fn task_rules_with_timed_out() -> JsonMap {
        let mut rules = Self::task_rules(false);
        if let Some(handles) = rules.get_mut("handles").and_then(Value::as_object_mut) {
            handles.insert("timed_out".into(), json!({"max": 50}));
        }
        rules
    }

    pub fn workflow_call_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "workflowId": {"type": "string", "minLength": 1},
                "version": {
                    "anyOf": [
                        {"type": "string"},
                        {"type": "object", "minProperties": 1, "maxProperties": 1}
                    ]
                },
                "versionTag": {"type": "string", "minLength": 1},
                "context": {"type": "object"},
                "event": {"type": "object"},
                "input": {
                    "type": "object",
                    "properties": {"map": {"type": "object"}},
                    "required": ["map"],
                    "additionalProperties": false
                },
                "output": {
                    "type": "object",
                    "properties": {"map": {"type": "object"}},
                    "required": ["map"],
                    "additionalProperties": false
                },
                "bindVariables": {"type": "boolean"},
                "async": {"type": "boolean"},
                "detached": {"type": "boolean"}
            },
            "allOf": [{
                "if": {"properties": {"detached": {"const": true}}, "required": ["detached"]},
                "then": {"properties": {"async": {"const": true}}, "required": ["async"]}
            }],
            "required": ["workflowId"]
        }))
    }

    pub fn entity_call_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "resource": {"type": "string", "minLength": 1},
                "target": {"type": "object", "required": ["type", "key", "handler"]},
                "input": {}
            },
            "required": ["target"]
        }))
    }

    pub fn log_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "level": {"type": "string"},
                "message": {"type": "string", "minLength": 1},
                "fields": {"type": "object"}
            },
            "required": ["message"]
        }))
    }

    pub fn delay_schema() -> JsonMap {
        let mut schema = Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "durationMs": {"type": "integer", "minimum": 1, "maximum": MAX_TIMER_MS},
                "until": {"type": "string", "minLength": 1}
            }
        }));
        schema.insert(
            "anyOf".into(),
            json!([
                {"required": ["durationMs"]},
                {"required": ["until"]}
            ]),
        );
        schema
    }

    pub fn set_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "set": {"type": "object"},
                "unset": {"type": "array", "items": {"type": "string", "minLength": 1}}
            },
            "additionalProperties": false
        }))
    }

    pub fn state_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "op": {"type": "string", "enum": ["get", "set", "delete", "list", "diff"]},
                "scope": {"type": "string", "enum": ["execution", "root_execution", "entity", "workflow", "namespace"]},
                "namespace": {"type": "string", "minLength": 1},
                "key": {"type": "string", "minLength": 1},
                "default": {},
                "required": {"type": "boolean"},
                "value": {},
                "expectedRevision": {"type": "integer", "minimum": 0},
                "createOnly": {"type": "boolean"},
                "prefix": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 1024},
                "includeValues": {"type": "boolean"},
                "update": {"type": "boolean"}
            },
            "required": ["scope"]
        }))
    }

    pub fn wait_event_schema() -> JsonMap {
        Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "resource": {"type": "string", "minLength": 1},
                "eventName": {"type": "string", "minLength": 1},
                "correlationKey": {"type": "string", "minLength": 1},
                "timeoutMs": {"type": "integer", "minimum": 1, "maximum": MAX_TIMER_MS},
                "match": {"type": "object"},
            },
            "required": ["eventName", "correlationKey", "timeoutMs"]
        }))
    }

    /// The input of a terminal node is its output, so any field is valid. Only an HTTP response has
    /// fields that the engine checks.
    pub fn end_schema() -> JsonMap {
        let mut schema = Self::closed_schema(json!({
            "type": "object",
            "properties": {
                "kind": {}, "statusCode": {}, "body": {}, "headers": {},
                "eventType": {}, "payload": {}, "result": {}
            },
            "if": {"properties": {"kind": {"const": "http"}}, "required": ["kind"]},
            "then": {
                "properties": {
                    "statusCode": {"type": "integer", "minimum": 100, "maximum": 599},
                    "headers": {"type": "object", "additionalProperties": {"type": "string"}}
                }
            }
        }));
        schema.insert("additionalProperties".into(), Value::Bool(true));
        schema
    }

    pub fn lock_schema() -> JsonMap {
        Self::control_schema(
            [
                ("key", json!({"type":"string","minLength":1})),
                (
                    "mode",
                    json!({"type":"string","enum":["acquire","release","renew"]}),
                ),
                ("expectedRevision", json!({"type":"integer","minimum":0})),
                ("fencingToken", json!({"type":"string","minLength":1})),
            ],
            &["key"],
        )
    }

    pub fn signal_schema() -> JsonMap {
        Self::control_schema(
            [
                ("target", json!({"type":"object"})),
                ("signal", json!({"type":"string","minLength":1})),
                ("payload", json!({})),
                (
                    "onConflict",
                    json!({"type":"string","enum":["overwrite","ignore","enqueue"]}),
                ),
            ],
            &["target", "signal"],
        )
    }

    pub fn promise_schema() -> JsonMap {
        Self::control_schema(
            [
                (
                    "mode",
                    json!({"type":"string","enum":["wait","resolve","reject"]}),
                ),
                ("name", json!({"type":"string","minLength":1})),
                ("token", json!({"type":"string","minLength":1})),
                ("value", json!({})),
                ("of", json!({"type":"array","items":{"type":"object"}})),
                ("combinator", json!({"type":"string","enum":["all","any"]})),
                (
                    "timeoutMs",
                    json!({"type":"integer","minimum":1,"maximum":MAX_TIMER_MS}),
                ),
            ],
            &["mode"],
        )
    }

    pub fn for_each_schema() -> JsonMap {
        let mut schema = Self::control_schema(
            [
                ("items", json!({"type":"array"})),
                (
                    "combinations",
                    json!({
                        "type":"object",
                        "additionalProperties":false,
                        "properties": {
                            "mode": {"type":"string","enum":["cartesian","list"]},
                            "dimensions": {
                                "anyOf":[
                                    {"type":"array","minItems":2},
                                    {"type":"object"},
                                    {"type":"string","minLength":1}
                                ]
                            },
                            "input": {
                                "anyOf":[
                                    {"type":"array","items":{"type":"array"}},
                                    {"type":"object"},
                                    {"type":"string","minLength":1}
                                ]
                            }
                        },
                        "required":["mode"],
                        "oneOf":[
                            {"required":["dimensions"],"not":{"required":["input"]}},
                            {"required":["input"],"not":{"required":["dimensions"]}}
                        ]
                    }),
                ),
                (
                    "as",
                    json!({"type":"string","minLength":1,"default":DEFAULT_ITEM_BINDING}),
                ),
                ("body", json!({"type":"array"})),
                (
                    "maxConcurrency",
                    json!({"type":"integer","minimum":1,"maximum":MAX_FOR_EACH_CONCURRENCY,"default":DEFAULT_CONCURRENCY}),
                ),
                (
                    "onError",
                    json!({"type":"string","enum":["fail_fast","collect"]}),
                ),
                (
                    "aggregate",
                    json!({
                        "type":"object",
                        "additionalProperties":false,
                        "properties": {
                            "mode": {"type":"string","enum":["concat","join","pick"]},
                            "source": {"type":"string","enum":["results","failed"]},
                            "index": {"type":"integer","minimum":0}
                        },
                        "required":["mode","source"],
                        "allOf":[
                            {
                                "if":{"properties":{"mode":{"const":"pick"}}},
                                "then":{},
                                "else":{"not":{"required":["index"]}}
                            }
                        ]
                    }),
                ),
            ],
            &["body"],
        );
        schema.insert(
            "anyOf".into(),
            json!([
                {"required":["items"],"not":{"required":["combinations"]}},
                {"required":["combinations"],"not":{"required":["items"]}}
            ]),
        );
        schema
    }

    pub fn while_schema() -> JsonMap {
        Self::control_schema(
            [
                ("condition", json!({"type":"object"})),
                ("body", json!({"type":"array"})),
                (
                    "limit",
                    json!({"type":"integer","minimum":1,"maximum":10000}),
                ),
                (
                    "onLimit",
                    json!({"type":"string","enum":["fail","complete","pause"]}),
                ),
                ("intervalMs", json!({"type":"integer","minimum":0})),
            ],
            &["condition", "body", "limit"],
        )
    }

    pub fn try_schema() -> JsonMap {
        Self::control_schema(
            [
                ("body", json!({"type":"array"})),
                (
                    "compensate",
                    json!({
                        "type":"array",
                        "items":{
                            "type":"object",
                            "properties":{
                                "for":{"type":"string","minLength":1},
                                "with":{"type":"object"}
                            },
                            "required":["for", "with"],
                            "additionalProperties":false
                        }
                    }),
                ),
                ("finally", json!({"type":"array"})),
            ],
            &["body"],
        )
    }

    pub fn continue_as_new_schema() -> JsonMap {
        Self::control_schema(
            [
                ("event", json!({"type":"object"})),
                (
                    "carryState",
                    json!({"type":"array","items":{"type":"string"}}),
                ),
            ],
            &["event", "carryState"],
        )
    }

    pub fn human_task_schema() -> JsonMap {
        Self::control_schema(
            [
                ("taskId", json!({"type":"string","minLength":1})),
                ("title", json!({"type":"string","minLength":1})),
                ("description", json!({"type":"string"})),
                ("form", json!({"type":"array"})),
                ("assignee", json!({"type":"object"})),
                (
                    "timeoutMs",
                    json!({"type":"integer","minimum":1,"maximum":MAX_TIMER_MS}),
                ),
                ("reminder", json!({"type":"object"})),
                (
                    "onExpire",
                    json!({"type":"string","enum":["fail","continue"]}),
                ),
                (
                    "onCancel",
                    json!({"type":"string","enum":["fail","continue"]}),
                ),
            ],
            &["taskId", "title"],
        )
    }

    fn control_schema<const N: usize>(
        properties: [(&str, Value); N],
        required: &[&str],
    ) -> JsonMap {
        let mut schema = json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {}
        })
        .as_object()
        .cloned()
        .unwrap_or_default();
        let property_map = properties
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect::<JsonMap>();
        schema.insert("properties".into(), Value::Object(property_map));
        schema.insert("required".into(), json!(required));
        schema
    }

    fn closed_schema(value: Value) -> JsonMap {
        let Value::Object(mut map) = value else {
            return JsonMap::new();
        };
        map.insert("additionalProperties".into(), Value::Bool(false));
        map
    }
}

#[cfg(test)]
mod tests {
    use crate::operators::schema::OperatorSchemaBuilder;
    use serde_json::{Value, json};

    #[test]
    fn configurable_builtin_schemas_are_closed_and_have_the_expected_shape() {
        // Arrange
        let schemas = [
            OperatorSchemaBuilder::workflow_call_schema(),
            OperatorSchemaBuilder::delay_schema(),
            OperatorSchemaBuilder::set_schema(),
            OperatorSchemaBuilder::state_schema(),
            OperatorSchemaBuilder::wait_event_schema(),
            OperatorSchemaBuilder::signal_schema(),
            OperatorSchemaBuilder::for_each_schema(),
        ];

        let task = OperatorSchemaBuilder::task_rules(false);
        let terminal = OperatorSchemaBuilder::task_rules(true);
        let open = OperatorSchemaBuilder::object_schema(true);
        let closed = OperatorSchemaBuilder::object_schema(false);
        // Act
        let empty = OperatorSchemaBuilder::closed_schema(Value::String("not-an-object".into()));

        // Assert
        assert!(schemas.iter().all(|schema| {
            schema.get("type") == Some(&Value::String("object".into()))
                && schema.get("additionalProperties") == Some(&Value::Bool(false))
        }));
        assert_eq!(task["role"], "task");
        assert_eq!(terminal["role"], "terminal");
        assert_eq!(open["additionalProperties"], true);
        assert_eq!(closed["additionalProperties"], false);
        assert!(empty.is_empty());
        assert!(schemas[1].get("anyOf").is_some());
        assert_eq!(
            schemas[4]["properties"]["timeoutMs"]["maximum"],
            31_536_000_000_u64
        );
        assert!(schemas[4]["properties"].get("onTimeout").is_none());
        for schema in [
            OperatorSchemaBuilder::wait_callback_schema(),
            OperatorSchemaBuilder::promise_schema(),
            OperatorSchemaBuilder::human_task_schema(),
        ] {
            assert_eq!(
                schema["properties"]["timeoutMs"]["maximum"],
                31_536_000_000_u64
            );
        }
        assert!(
            OperatorSchemaBuilder::wait_callback_schema()["required"]
                .as_array()
                .is_some_and(|required| required.contains(&Value::String("timeoutMs".into())))
        );
        assert_eq!(
            schemas[5]["properties"]["onConflict"]["enum"],
            json!(["overwrite", "ignore", "enqueue"])
        );
        assert!(schemas[6].get("anyOf").is_some());
        assert_eq!(
            schemas[6]["properties"]["aggregate"]["properties"]["source"]["enum"],
            json!(["results", "failed"])
        );
    }
}
