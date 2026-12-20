use crate::contracts::ports::OperatorRegistry;
use crate::domain::node::ControlNode;
use crate::domain::utils::{JsonMap, SUPPORTED_DSL_RANGE};
use crate::expressions::{
    CATALOG_VERSION, OPERATORS, OperatorDescriptor, OperatorShape, REFERENCE_PREFIXES, ResultKind,
};
use serde_json::{Value, json};

pub struct DslSchemaBuilder;

impl DslSchemaBuilder {
    pub(crate) fn build_dsl_schema(registry: &dyn OperatorRegistry) -> JsonMap {
        let expression_operators: JsonMap = OPERATORS
            .iter()
            .map(|descriptor| {
                (
                    descriptor.name.to_string(),
                    json!({
                        "catalogVersion": CATALOG_VERSION,
                        "introducedIn": descriptor.introduced_in,
                        "shape": Self::shape_name(descriptor.shape),
                        "result": Self::result_kind_name(descriptor.result),
                        "fields": descriptor.fields.iter().map(|field| json!({
                            "name": field.name,
                            "kind": Self::result_kind_name(field.kind)
                        })).collect::<Vec<_>>(),
                        "pure": descriptor.pure,
                        "summary": descriptor.summary,
                        "example": descriptor.example
                    }),
                )
            })
            .collect();

        let reference_prefixes: JsonMap = REFERENCE_PREFIXES
            .iter()
            .map(|(prefix, description)| {
                let scoped = matches!(*prefix, "@item" | "@outcome");
                let read_only = !matches!(*prefix, "@variables");
                (
                    (*prefix).to_string(),
                    json!({
                        "description": description,
                        "scoped": scoped,
                        "readOnly": read_only,
                        "secret": *prefix == "@secret"
                    }),
                )
            })
            .collect();

        let supported = SUPPORTED_DSL_RANGE;
        let api_version_pattern = format!(
            "^{}\\.{}\\.(0|[1-9][0-9]*)$",
            supported.min.major, supported.min.minor
        );
        let api_version_schema = json!({
            "type": "string",
            "description": format!("Supported DSL versions: {supported}"),
            "pattern": api_version_pattern,
        });

        let mut properties = Self::object(json!({
            "api_version": api_version_schema,
            "workflow": Self::workflow_schema(),
            "hooks": Self::lifecycle_hooks_schema(registry),
            "consts": {
                "type": "array",
                "description": "Ordered immutable document constants resolved at load time.",
                "maxItems": 128,
                "items": {
                    "type": "object",
                    "minProperties": 1,
                    "maxProperties": 1,
                    "additionalProperties": Self::expression_or_data_schema()
                }
            },
            "retry_profiles": {
                "type": "object",
                "maxProperties": 64,
                "additionalProperties": Self::retry_policy_schema()
            },
            "node_templates": {
                "type": "object",
                "maxProperties": 64,
                "additionalProperties": {
                    "type": "object",
                    "required": ["input_schema", "template"],
                    "properties": {
                        "description": {"type": "string"},
                        "input_schema": {"type": "object"},
                        "output_schema": {"type": ["object", "null"]},
                        "template": {"type": "object"}
                    },
                    "additionalProperties": false
                }
            },
            "sensitive_data": {
                "type": "array",
                "description": "Field names to redact in execution API responses.",
                "items": {"type": "string", "minLength": 1}
            },
            "metrics_policy": Self::metrics_policy_schema(),
            "resultStorePolicy": Self::result_store_policy_schema(),
            "output_mode": {
                "type": "string",
                "description": "When set to none, the workflow produces no business output for the caller.",
                "enum": ["none"]
            },
            "completion_policy": {
                "type": "string",
                "description": "How terminal nodes determine workflow completion output.",
                "enum": ["first_terminal", "all_active_terminals", "none"]
            },
            "expressionOperators": {
                "type": "object",
                "description": "Supported $-prefixed expression operators.",
                "properties": expression_operators
            },
            "referencePrefixes": {
                "type": "object",
                "description": "Supported @-prefixed reference string prefixes.",
                "properties": reference_prefixes
            }
        }));
        properties.insert("nodes".into(), Self::nodes_schema(registry));
        properties.insert("edges".into(), Self::edges_schema());

        let mut schema = Self::object(json!({
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$id": "https://flektor.io/schema/definition.json",
            "title": "WorkflowDefinition",
            "type": "object",
            "description": "Declarative workflow definition DSL (nodes, edges, expressions).",
            "required": ["api_version", "workflow", "nodes"],
            "properties": properties
        }));
        let mut definitions = Self::edge_definitions();
        if let Value::Object(definitions) = &mut definitions {
            definitions.insert("expressionObject".into(), Self::expression_object_schema());
            definitions.insert("expressionOrData".into(), Self::expression_or_data_schema());
        }
        schema.insert("$defs".into(), definitions);
        schema
    }

    fn workflow_schema() -> Value {
        json!({
            "type": "object",
            "required": ["id", "event_schema", "entry"],
            "properties": {
                "id": {"type": "string", "minLength": 1},
                "name": {"type": "string"},
                "entry": {"type": "array", "items": {"type": "string", "minLength": 1}, "minItems": 1},
                "completion_policy": {"type": "string", "enum": ["first_terminal", "all_active_terminals", "all_completed", "none"]},
                "response_node": {"type": ["string", "null"], "minLength": 1},
                "input_schema": {"type": ["object", "null"]},
                "event_schema": {"type": "object"},
                "event_mapping": {"type": ["object", "null"]},
                "sensitive_data": {"type": "array", "items": {"type": "string"}},
                "output_mode": {"type": ["string", "null"], "enum": ["none", null]},
                "metrics_policy": {"type": ["object", "null"]},
                "store_policy": {"type": ["object", "null"]},
                "runtime_profile": Self::runtime_profile_schema(),
                "placement": Self::worker_selector_schema(),
                "queue": {"type": ["string", "null"], "minLength": 1}
            },
            "additionalProperties": false
        })
    }

    fn runtime_profile_schema() -> Value {
        json!({
            "type": ["object", "null"],
            "description": "Runtime profile the workflow runs against. The host resolves it to a pinned version before the execution is admitted.",
            "required": ["profileId"],
            "properties": {
                "profileId": {"type": "string", "minLength": 1},
                "version": {
                    "type": "object",
                    "required": ["kind"],
                    "properties": {
                        "kind": {"type": "string", "enum": ["latestAtAdmission", "pinned"]},
                        "value": {"type": "integer", "minimum": 1}
                    },
                    "additionalProperties": false
                },
                "namespace": {"type": ["string", "null"], "minLength": 1}
            },
            "additionalProperties": false
        })
    }

    fn nodes_schema(registry: &dyn OperatorRegistry) -> Value {
        let mut kinds: Vec<String> = registry
            .list_task_descriptors()
            .into_iter()
            .map(|descriptor| descriptor.kind)
            .collect();
        kinds.extend(
            ControlNode::ALL
                .into_iter()
                .map(|node| node.kind().to_owned()),
        );
        let mut item_properties = Self::node_properties();
        let mut kinds = kinds
            .into_iter()
            .map(|kind| match kind.as_str() {
                "DELAY" | "END" | "MAPPING" | "SET" | "WAIT_EVENT" | "WORKFLOW_CALL"
                | "ENTITY_CALL" => kind.to_ascii_lowercase(),
                _ if ControlNode::from_kind(&kind).is_some() => kind,
                _ => kind.to_ascii_uppercase(),
            })
            .collect::<Vec<_>>();
        kinds.sort();
        kinds.dedup();
        item_properties.insert("operation".into(), json!({"type": "string", "enum": kinds}));

        json!({
            "type": "array",
            "description": "Nodes in the workflow graph.",
            "minItems": 1,
            "items": {
                "type": "object",
                "required": ["id"],
                "properties": item_properties,
                "additionalProperties": Self::expression_or_data_schema()
            }
        })
    }

    fn lifecycle_hooks_schema(registry: &dyn OperatorRegistry) -> Value {
        let mut properties = Self::node_properties();
        properties.insert("operation".into(), json!({"type": "string"}));
        let node = json!({
            "type": "object",
            "required": ["id", "operation"],
            "properties": properties,
            "additionalProperties": false
        });
        let _ = registry;
        json!({
            "type": "object",
            "properties": {
                "init": {"oneOf": [node.clone(), {"type": "null"}]},
                "success": {"oneOf": [node.clone(), {"type": "null"}]},
                "failure": {"oneOf": [node.clone(), {"type": "null"}]},
                "cancelled": {"oneOf": [node.clone(), {"type": "null"}]},
                "exit": {"oneOf": [node, {"type": "null"}]}
            },
            "additionalProperties": false
        })
    }

    fn node_properties() -> JsonMap {
        let mut properties = Self::object(json!({
            "id": {"type": "string", "minLength": 1},
            "template": {"type": ["string", "null"]},
            "with": {"type": "object"},
            "output_schema": {"type": ["object", "null"]},
            "input": Self::expression_or_data_schema(),
            "preconditions": {
                "type": "array",
                "items": {
                    "type": "object",
                    "required": ["condition"],
                    "properties": {
                        "condition": Self::expression_object_schema(),
                        "negate": {"type": "boolean"},
                        "id": {"type": ["string", "null"], "minLength": 1}
                    },
                    "additionalProperties": false
                }
            },
            "policies": Self::policies_schema()
        }));
        properties.insert("cache".into(), Self::cache_schema());
        properties.insert("flowControl".into(), Self::flow_control_schema());
        properties.insert("respond".into(), json!({"type": "boolean"}));
        properties.insert(
            "acknowledgeDuplicateEffects".into(),
            json!({"type": "boolean"}),
        );
        properties.insert("placement".into(), Self::worker_selector_schema());
        properties
    }

    fn worker_selector_schema() -> Value {
        json!({
            "type": ["object", "null"],
            "properties": {
                "requiredLabels": {"type": "object", "additionalProperties": {"type": "string"}},
                "requiredCapabilities": {"type": "array", "items": {"type": "string", "minLength": 1}, "uniqueItems": true},
                "forbiddenLabels": {"type": ["object", "null"], "additionalProperties": {"type": "string"}},
                "scope": {"type": ["string", "null"], "minLength": 1},
                "locality": {"type": "string", "enum": ["local", "remote", "any"]}
            },
            "additionalProperties": false
        })
    }

    fn flow_control_schema() -> Value {
        json!({
            "oneOf": [
                {
                    "type": "object",
                    "required": ["concurrency"],
                    "properties": {
                        "concurrency": {
                            "type": "object",
                            "required": ["key", "limit"],
                            "properties": {
                                "key": Self::expression_or_data_schema(),
                                "limit": {"type": "integer", "minimum": 1},
                                "scope": {"type": "string", "enum": ["workflow", "trigger", "execution"]}
                            },
                            "additionalProperties": false
                        }
                    },
                    "additionalProperties": false
                },
                {
                    "type": "object",
                    "required": ["throttle"],
                    "properties": {
                        "throttle": {
                            "type": "object",
                            "required": ["limit", "periodMs", "key"],
                            "properties": {
                                "limit": {"type": "integer", "minimum": 1},
                                "periodMs": {"type": "integer", "minimum": 1},
                                "burst": {"type": "integer", "minimum": 0},
                                "key": Self::expression_or_data_schema()
                            },
                            "additionalProperties": false
                        }
                    },
                    "additionalProperties": false
                },
                {
                    "type": "object",
                    "required": ["rateLimit"],
                    "properties": {
                        "rateLimit": {
                            "type": "object",
                            "required": ["limit", "periodMs", "key"],
                            "properties": {
                                "limit": {"type": "integer", "minimum": 1},
                                "periodMs": {"type": "integer", "minimum": 1},
                                "key": Self::expression_or_data_schema()
                            },
                            "additionalProperties": false
                        }
                    },
                    "additionalProperties": false
                },
                {
                    "type": "object",
                    "required": ["debounce"],
                    "properties": {
                        "debounce": {
                            "type": "object",
                            "required": ["periodMs", "timeoutMs"],
                            "properties": {
                                "periodMs": {"type": "integer", "minimum": 1},
                                "timeoutMs": {"type": "integer", "minimum": 1}
                            },
                            "additionalProperties": false
                        }
                    },
                    "additionalProperties": false
                },
                {
                    "type": "object",
                    "required": ["singleton"],
                    "properties": {
                        "singleton": {
                            "type": "object",
                            "required": ["key", "mode"],
                            "properties": {
                                "key": Self::expression_or_data_schema(),
                                "mode": {"type": "string", "enum": ["skip", "cancel"]},
                                "reason": {"type": ["string", "null"], "minLength": 1}
                            },
                            "additionalProperties": false
                        }
                    },
                    "additionalProperties": false
                }
            ]
        })
    }

    fn policies_schema() -> Value {
        let mut retries = Self::retry_policy_schema();
        retries["type"] = json!(["object", "null"]);
        json!({
            "type": "object",
            "properties": {
                "timeout": {"type": ["integer", "null"], "minimum": 1, "maximum": 600000},
                "retries": retries,
                "retry_profile": {"type": ["string", "null"], "minLength": 1},
                "simulation": {"type": ["object", "null"]},
                "compensate_with": {"type": ["string", "null"], "minLength": 1},
                "cache": {"type": ["object", "null"]},
                "circuit_breaker": {
                    "type": ["object", "null"],
                    "properties": {
                        "group": {"type": "string", "minLength": 1},
                        "threshold": {"type": "integer", "minimum": 1},
                        "open_for_ms": {"type": "integer", "minimum": 1}
                        ,"key": Self::expression_or_data_schema()
                    },
                    "required": ["group"],
                    "additionalProperties": false
                },
                "on_failure": {"type": ["string", "null"], "enum": ["fail", "continue", null]},
                "on_skip": {"type": ["string", "null"], "enum": ["propagate", "continue", "mark_success", null]},
                "repeat": Self::repeat_policy_schema()
            },
            "additionalProperties": false
        })
    }

    fn repeat_policy_schema() -> Value {
        json!({
            "type": ["object", "null"],
            "required": ["mode", "condition", "interval_ms", "limit"],
            "properties": {
                "mode": {"type": "string", "enum": ["while", "until"]},
                "condition": Self::expression_object_schema(),
                "interval_ms": {"type": "integer", "minimum": 0},
                "backoff_multiplier": {"type": ["number", "null"], "minimum": 1},
                "max_interval_ms": {"type": ["integer", "null"], "minimum": 1},
                "limit": {"type": "integer", "minimum": 1},
                "on_limit": {"type": "string", "enum": ["fail", "complete", "pause"]},
                "jitter": {"type": ["number", "null"], "minimum": 0, "maximum": 1}
            },
            "additionalProperties": false
        })
    }

    fn cache_schema() -> Value {
        json!({
            "type": "object",
            "description": "Provider-neutral result memoization contract for nodes.",
            "properties": {
                "label": {"type": "string"},
                "store": {"type": "string"},
                "identity": Self::expression_or_data_schema(),
                "prefix": Self::expression_or_data_schema(),
                "hashFrom": Self::expression_or_data_schema(),
                "inputFields": {"type": "array", "items": {"type": "string"}},
                "generationKey": {"type": "string"},
                "modes": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": ["exact", "prefix", "generation", "killSwitch"]
                    }
                },
                "defaultEffect": {"type": "string", "enum": ["soft", "hard", "both"]},
                "indexMembers": {"type": "boolean"}
            }
        })
    }

    fn edges_schema() -> Value {
        json!({
            "type": "array",
            "description": "Authored control-flow edges. Node-local triggers are not part of the authoring format.",
            "items": {"$ref": "#/$defs/edge"}
        })
    }

    fn retry_policy_schema() -> Value {
        json!({
            "type": "object",
            "required": ["max_attempts", "backoff_ms"],
            "properties": {
                "max_attempts": {"type": "integer", "minimum": 1, "maximum": 10},
                "backoff_ms": {"type": "integer", "minimum": 0, "maximum": 300000},
                "max_backoff_ms": {"type": "integer", "minimum": 1, "maximum": 600000},
                "backoff_multiplier": {"type": "number", "minimum": 1},
                "retry_on": {
                    "type": "object",
                    "properties": {
                        "http_statuses": {
                            "type": "array",
                            "minItems": 1,
                            "items": {"type": "integer", "minimum": 100, "maximum": 599}
                        },
                        "error_codes": {
                            "type": "array",
                            "minItems": 1,
                            "items": {"type": "string", "minLength": 1}
                        },
                        "transport_kinds": {
                            "type": "array",
                            "minItems": 1,
                            "items": {"type": "string", "minLength": 1}
                        },
                        "domain_codes": {
                            "type": "array",
                            "minItems": 1,
                            "items": {"type": "string", "minLength": 1}
                        }
                    },
                    "additionalProperties": false
                }
            }
        })
    }

    fn metrics_policy_schema() -> Value {
        json!({
            "type": "object",
            "description": "Allowlisted scalar observations emitted from terminal node outputs.",
            "properties": {
                "observations": {
                    "type": "array",
                    "maxItems": 100,
                    "items": {
                        "type": "object",
                        "required": ["name", "type", "path"],
                        "properties": {
                            "name": {
                                "type": "string",
                                "minLength": 1,
                                "maxLength": 64,
                                "pattern": "^[a-zA-Z][a-zA-Z0-9_.-]*$"
                            },
                            "type": {"type": "string", "enum": ["boolean", "number", "counter", "category"]},
                            "path": {"type": "string", "minLength": 1, "maxLength": 256},
                            "maxValueLength": {"type": "integer", "minimum": 1, "maximum": 256},
                            "maxCardinality": {"type": "integer", "minimum": 1, "maximum": 1000}
                        },
                        "additionalProperties": false
                    }
                }
            },
            "additionalProperties": false
        })
    }

    fn result_store_policy_schema() -> Value {
        json!({
            "type": "object",
            "description": "Runtime-enabled result store policy; persists execution results asynchronously after terminal status.",
            "properties": {
                "destinations": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["kind"],
                        "properties": {
                            "kind": {"type": "string"},
                            "mode": {"type": "string"},
                            "ttlSeconds": {"type": "integer", "minimum": 1},
                            "bucketRef": {"type": "string"},
                            "keyTemplate": {"type": "string"},
                            "connectionId": {"type": "string"}
                        },
                        "additionalProperties": false
                    }
                },
                "redact": {"type": "boolean"},
                "redactFields": {"type": "array", "items": {"type": "string", "minLength": 1}},
                "includeActivities": {
                    "oneOf": [
                        {"type": "string", "enum": ["*"]},
                        {"type": "array", "items": {"type": "string"}}
                    ]
                },
                "tags": {
                    "type": "object",
                    "properties": {
                        "static": {"type": "object", "additionalProperties": {"type": "string"}},
                        "fromContext": {"type": "array", "items": {"type": "string"}}
                    },
                    "additionalProperties": false
                }
            },
            "additionalProperties": false
        })
    }

    fn expression_object_schema() -> Value {
        let branches = OPERATORS
            .iter()
            .map(|descriptor| {
                let operator = descriptor.name;
                let argument = Self::operator_argument_schema(descriptor);
                json!({
                    "type": "object",
                    "required": [operator],
                    "additionalProperties": false,
                    "properties": { operator: argument }
                })
            })
            .collect::<Vec<_>>();

        json!({ "oneOf": branches })
    }

    fn operator_argument_schema(descriptor: &OperatorDescriptor) -> Value {
        match descriptor.shape {
            OperatorShape::Unary => json!({
                "anyOf": [
                    Self::expression_or_data_schema(),
                    {
                        "type": "array",
                        "minItems": 1,
                        "maxItems": 1,
                        "items": Self::expression_or_data_schema()
                    }
                ]
            }),
            OperatorShape::FixedArray(arity) => json!({
                "type": "array",
                "minItems": arity,
                "maxItems": arity,
                "items": Self::expression_or_data_schema()
            }),
            OperatorShape::VariadicArray => {
                let min_items = usize::from(matches!(
                    descriptor.name,
                    "$all" | "$any" | "$coalesce" | "$merge"
                ));
                json!({
                    "type": "array",
                    "minItems": min_items,
                    "items": Self::expression_or_data_schema()
                })
            }
            OperatorShape::Object { required, optional } => {
                let properties = descriptor
                    .fields
                    .iter()
                    .map(|field| {
                        (
                            field.name.to_string(),
                            Self::field_argument_schema(field.kind),
                        )
                    })
                    .collect::<JsonMap>();
                json!({
                    "type": "object",
                    "required": required,
                    "properties": properties,
                    "additionalProperties": false,
                    "x-optionalFields": optional
                })
            }
            OperatorShape::Aggregate => {
                let properties = descriptor
                    .fields
                    .iter()
                    .map(|field| {
                        (
                            field.name.to_string(),
                            Self::field_argument_schema(field.kind),
                        )
                    })
                    .collect::<JsonMap>();
                json!({
                    "oneOf": [
                        {
                            "type": "array",
                            "items": Self::expression_or_data_schema()
                        },
                        {
                            "type": "object",
                            "required": ["from"],
                            "properties": properties,
                            "additionalProperties": false
                        }
                    ]
                })
            }
            OperatorShape::Formula => {
                let properties = descriptor
                    .fields
                    .iter()
                    .map(|field| {
                        (
                            field.name.to_string(),
                            Self::field_argument_schema(field.kind),
                        )
                    })
                    .collect::<JsonMap>();
                json!({
                    "oneOf": [
                        {"type": "string"},
                        {
                            "type": "object",
                            "required": ["formula"],
                            "properties": properties,
                            "additionalProperties": false
                        }
                    ]
                })
            }
        }
    }

    fn field_argument_schema(kind: ResultKind) -> Value {
        let mut schema = Self::expression_or_data_schema();
        if let Value::Object(fields) = &mut schema {
            fields.insert(
                "description".to_string(),
                Value::String(format!(
                    "Expression or data expected to resolve to a {} value.",
                    Self::result_kind_name(kind)
                )),
            );
        }
        schema
    }

    fn shape_name(shape: OperatorShape) -> &'static str {
        match shape {
            OperatorShape::Unary => "unary",
            OperatorShape::FixedArray(_) => "fixedArray",
            OperatorShape::VariadicArray => "variadicArray",
            OperatorShape::Object { .. } => "object",
            OperatorShape::Aggregate => "aggregate",
            OperatorShape::Formula => "formula",
        }
    }

    fn result_kind_name(kind: ResultKind) -> &'static str {
        match kind {
            ResultKind::Boolean => "boolean",
            ResultKind::Number => "number",
            ResultKind::Text => "text",
            ResultKind::Collection => "collection",
            ResultKind::Object => "object",
            ResultKind::Any => "any",
        }
    }

    fn at_reference_string_schema() -> Value {
        json!({
            "type": "string",
            "minLength": 2,
            "pattern": "^@",
            "description": "DSL reference (e.g. @event.body.userId, @node.Map.output.field)."
        })
    }

    fn expression_or_data_schema() -> Value {
        json!({
            "oneOf": [
                {"$ref": "#/$defs/expressionObject"},
                Self::at_reference_string_schema(),
                {"type": "object"},
                {"type": "array"},
                {"type": "string"},
                {"type": "number"},
                {"type": "boolean"},
                {"type": "null"}
            ]
        })
    }

    fn edge_definitions() -> Value {
        json!({
            "edgeOutcome": {
                "type": "string",
                "enum": ["succeeded", "failed", "skipped"]
            },
            "nodeRef": {
                "type": "object",
                "required": ["node"],
                "properties": {
                    "node": {"type": "string", "minLength": 1},
                    "on": {"type": ["string", "null"], "enum": ["succeeded", "failed", "skipped", null]},
                    "when": {"type": ["object", "null"]},
                    "weight": {"type": "integer", "minimum": 1}
                },
                "additionalProperties": false
            },
            "endpoint": {
                "oneOf": [
                    {"type": "string", "minLength": 1},
                    {"$ref": "#/$defs/nodeRef"},
                    {
                        "type": "object",
                        "required": ["all"],
                        "properties": {"all": {"type": "array", "minItems": 1, "items": {"$ref": "#/$defs/endpoint"}}},
                        "additionalProperties": false
                    },
                    {
                        "type": "object",
                        "required": ["any"],
                        "properties": {
                            "any": {"type": "array", "minItems": 1, "items": {"$ref": "#/$defs/endpoint"}},
                            "select": {"type": ["string", "null"], "enum": ["exclusive", "weighted", null]}
                        },
                        "additionalProperties": false
                    }
                ]
            },
            "edge": {
                "type": "object",
                "required": ["from", "to"],
                "properties": {
                    "from": {"$ref": "#/$defs/endpoint"},
                    "to": {"$ref": "#/$defs/endpoint"},
                    "on": {"type": ["string", "null"], "enum": ["succeeded", "failed", "skipped", null]},
                    "when": {"type": ["object", "null"]}
                },
                "additionalProperties": false
            }
        })
    }

    fn object(value: Value) -> JsonMap {
        match value {
            Value::Object(map) => map,
            _ => JsonMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::JsonMap;
    use crate::expressions::{CATALOG_VERSION, OperatorCatalog};
    use crate::operators::BuiltinOperators;
    use crate::operators::dsl_schema::{DslSchemaBuilder, OPERATORS, REFERENCE_PREFIXES};
    use serde_json::{Value, json};

    fn schema() -> JsonMap {
        let registry = BuiltinOperators::with_builtins().expect("registry");
        DslSchemaBuilder::build_dsl_schema(&registry)
    }

    fn at(schema: &JsonMap, path: &str) -> Value {
        let mut current = Value::Object(schema.clone());
        for segment in path.split('.') {
            current = current
                .get(segment)
                .cloned()
                .unwrap_or_else(|| panic!("{path}: missing segment {segment}"));
        }
        current
    }

    #[test]
    fn the_envelope_matches_the_go_document() {
        // Arrange
        let schema = schema();

        // Act
        let title = at(&schema, "title");
        let schema_type = at(&schema, "type");
        let draft = at(&schema, "$schema");
        let required = at(&schema, "required");
        let consts_max_items = at(&schema, "properties.consts.maxItems");
        let const_item_max_properties = at(&schema, "properties.consts.items.maxProperties");

        // Assert
        assert_eq!(title, "WorkflowDefinition");
        assert_eq!(schema_type, "object");
        assert_eq!(draft, "https://json-schema.org/draft/2020-12/schema");
        assert_eq!(
            required,
            serde_json::json!(["api_version", "workflow", "nodes"])
        );
        assert_eq!(consts_max_items, 128);
        assert_eq!(const_item_max_properties, 1);
    }

    #[test]
    fn dsl_api_version_schema_allows_only_the_supported_patch_series() {
        let schema = schema();
        let api_version = at(&schema, "properties.api_version");

        assert_eq!(api_version["pattern"], "^1\\.0\\.(0|[1-9][0-9]*)$");
        assert!(api_version.get("const").is_none());
    }

    #[test]
    fn the_type_enum_comes_from_the_registry_and_is_sorted() {
        // Arrange
        let schema = schema();
        let kinds = at(&schema, "properties.nodes.items.properties.operation.enum");
        // Act
        let kinds: Vec<&str> = kinds
            .as_array()
            .expect("array")
            .iter()
            .filter_map(Value::as_str)
            .collect();

        // Assert
        assert!(kinds.contains(&"end"), "{kinds:?}");
        let mut sorted = kinds.clone();
        sorted.sort_unstable();
        assert_eq!(kinds, sorted, "kinds must be sorted");
    }

    #[test]
    fn every_dsl_operator_is_published() {
        // Arrange
        let schema = schema();
        let published = at(&schema, "properties.expressionOperators.properties");
        let published = published.as_object().expect("object");
        // Act
        let missing = OperatorCatalog::names()
            .filter(|operator| !published.contains_key(*operator))
            .collect::<Vec<_>>();
        // Assert
        for operator in missing {
            assert!(published.contains_key(operator), "{operator} is missing");
        }
        assert_eq!(published.len(), OPERATORS.len());
    }

    #[test]
    fn operator_metadata_and_argument_schemas_follow_the_rust_catalog() {
        let schema = schema();
        let published = at(&schema, "properties.expressionOperators.properties");
        for descriptor in OPERATORS {
            let metadata = &published[descriptor.name];
            assert_eq!(metadata["catalogVersion"], CATALOG_VERSION);
            assert_eq!(metadata["introducedIn"], descriptor.introduced_in);
            assert_eq!(metadata["pure"], descriptor.pure);
            assert_eq!(metadata["summary"], descriptor.summary);
            assert_eq!(metadata["example"], descriptor.example);
            assert_eq!(
                metadata["fields"].as_array().map(Vec::len),
                Some(descriptor.fields.len())
            );
        }

        let branches = DslSchemaBuilder::expression_object_schema();
        let branches = branches["oneOf"].as_array().expect("operator branches");
        let sort = branches
            .iter()
            .find(|branch| branch["required"] == json!(["$sort"]))
            .expect("sort branch");
        let sort_argument = &sort["properties"]["$sort"];
        assert_eq!(sort_argument["type"], "object");
        assert_eq!(sort_argument["required"], json!(["from"]));
        assert!(sort_argument["properties"].get("by").is_some());

        assert_eq!(
            schema["$defs"]["expressionOrData"]["oneOf"][0]["$ref"],
            "#/$defs/expressionObject"
        );
    }

    #[test]
    fn every_reference_namespace_is_published() {
        // Arrange
        let schema = schema();
        let published = at(&schema, "properties.referencePrefixes.properties");
        let published = published.as_object().expect("reference prefix object");
        // Act
        let missing = REFERENCE_PREFIXES
            .iter()
            .filter(|(prefix, _)| !published.contains_key(*prefix))
            .collect::<Vec<_>>();
        // Assert
        for (prefix, _) in missing {
            assert!(published.contains_key(*prefix), "{prefix} is missing");
        }
        assert_eq!(published.len(), REFERENCE_PREFIXES.len());
    }

    #[test]
    fn the_expression_object_branch_covers_every_operator() {
        // Arrange
        let branches = DslSchemaBuilder::expression_object_schema();
        // Act
        let branches = branches
            .get("oneOf")
            .and_then(Value::as_array)
            .expect("oneOf array");
        // Assert
        assert_eq!(branches.len(), OPERATORS.len());
        assert!(
            branches
                .iter()
                .all(|branch| { branch.get("additionalProperties") == Some(&Value::Bool(false)) })
        );
    }

    #[test]
    fn the_limits_match_the_ones_the_validator_enforces() {
        // Arrange
        let schema = schema();
        // Act
        let node = "properties.nodes.items.properties";
        // Assert
        assert_eq!(
            at(
                &schema,
                &format!("{node}.policies.properties.timeout.minimum")
            ),
            1
        );
        assert_eq!(
            at(
                &schema,
                &format!("{node}.policies.properties.timeout.maximum")
            ),
            600000
        );
        assert_eq!(
            at(
                &schema,
                &format!("{node}.policies.properties.retries.properties.max_attempts.minimum")
            ),
            1
        );
        assert_eq!(
            at(
                &schema,
                &format!("{node}.policies.properties.retries.properties.max_attempts.maximum")
            ),
            10
        );
        assert_eq!(
            at(
                &schema,
                &format!("{node}.policies.properties.retries.required")
            ),
            serde_json::json!(["max_attempts", "backoff_ms"])
        );
    }

    #[test]
    fn authored_edges_publish_the_typed_shape() {
        // Arrange
        let schema = schema();
        let edges = at(&schema, "properties.edges");
        // Act
        let node_properties = at(&schema, "properties.nodes.items.properties");
        // Assert
        assert_eq!(
            edges["items"]["$ref"], "#/$defs/edge",
            "edges must be the public control-flow IR"
        );
        assert!(
            !node_properties
                .as_object()
                .unwrap()
                .contains_key("triggers")
        );
        assert_eq!(
            schema["$defs"]["edge"]["properties"]["from"]["$ref"],
            "#/$defs/endpoint"
        );
        assert_eq!(
            schema["$defs"]["endpoint"]["oneOf"][3]["properties"]["select"]["enum"],
            serde_json::json!(["exclusive", "weighted", null])
        );
    }

    #[test]
    fn the_document_is_serializable_and_stable() {
        // Arrange
        let first = serde_json::to_string(&schema()).expect("serializable");
        // Act
        let second = serde_json::to_string(&schema()).expect("serializable");
        // Assert
        assert_eq!(first, second);
        serde_json::from_str::<Value>(&first).expect("valid JSON");
    }
}
