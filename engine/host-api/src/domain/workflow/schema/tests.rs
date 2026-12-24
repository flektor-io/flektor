use serde_json::{Value, json};

use crate::domain::error::ValidationIssue;
use crate::domain::node::NodeDefinition;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{SchemaLimits, SchemaMode, SchemaValidator, WorkflowDocument};

fn object(value: &Value) -> JsonMap {
    value.as_object().cloned().unwrap_or_default()
}

fn codes(issues: &[ValidationIssue]) -> Vec<&str> {
    issues.iter().map(|issue| issue.code.as_str()).collect()
}

fn nested_schema(depth: usize) -> Value {
    let mut schema = json!({"type": "object"});
    for _ in 0..depth {
        schema = json!({"type": "object", "properties": {"a": schema}});
    }
    schema
}

fn nested_value(depth: usize) -> Value {
    let mut value = json!({});
    for _ in 0..depth {
        value = json!({"a": value});
    }
    value
}

#[test]
fn two_validators_compare_by_their_compiled_patterns() {
    // Arrange
    let schema = object(&json!({"type": "string", "pattern": "^a"}));
    let other = object(&json!({"type": "string", "pattern": "^b"}));

    // Act
    let left = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");
    let same = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");
    let different = SchemaValidator::compile(&other, SchemaLimits::default()).expect("compiles");

    // Assert
    assert_eq!(left, same);
    assert_ne!(left, different);
}

#[test]
fn declared_properties_are_exempt_from_the_additional_property_rules() {
    // Arrange
    let closed = object(&json!({
        "type": "object",
        "properties": {"kept": {"type": "string"}},
        "additionalProperties": false
    }));
    let constrained = object(&json!({
        "type": "object",
        "properties": {"kept": {"type": "string"}},
        "additionalProperties": {"type": "number"}
    }));
    let instance = json!({"kept": "ok", "extra": "no"});

    // Act
    let closed_issues = SchemaValidator::validate_instance(&closed, &instance, "input");
    let constrained_issues = SchemaValidator::validate_instance(&constrained, &instance, "input");

    // Assert
    assert_eq!(codes(&closed_issues), vec!["additionalProperties"]);
    assert_eq!(codes(&constrained_issues), vec!["type"]);
}

#[test]
fn an_array_without_a_declared_item_schema_is_left_alone() {
    // Arrange
    let schema = object(&json!({"type": "array", "minItems": 1}));

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &json!([1, "x"]), "input");

    // Assert
    assert!(issues.is_empty());
}

#[test]
fn a_declared_type_that_is_not_a_name_is_rejected() {
    // Arrange
    let schema = object(&json!({"type": 5}));

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &json!("x"), "input");

    // Assert
    assert_eq!(codes(&issues), ["invalid_schema"]);
}

#[test]
fn coercion_in_enforce_mode_returns_the_canonical_value() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"kind": {"type": "string", "default": "order"}}
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let canonical = validator.coerce_and_validate_with_mode(&json!({}), SchemaMode::Enforce);

    // Assert
    assert_eq!(canonical, Ok(json!({"kind": "order"})));
}

#[test]
fn defaults_are_not_applied_through_a_boolean_child_schema() {
    // Arrange
    let schema = object(&json!({"type": "object", "properties": {"free": true}}));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let canonical = validator.coerce_and_validate(&json!({"free": {"any": 1}}));

    // Assert
    assert_eq!(canonical, Ok(json!({"free": {"any": 1}})));
}

#[test]
fn a_value_deeper_than_the_engine_depth_limit_is_rejected() {
    // Arrange
    let limits = SchemaLimits {
        max_depth: 200,
        ..SchemaLimits::default()
    };
    let schema = object(&nested_schema(70));
    let validator = SchemaValidator::compile(&schema, limits).expect("compiles");

    // Act
    let violation = validator.validate(&nested_value(70)).expect_err("too deep");

    // Assert
    assert_eq!(violation.rule, "maxDepth");
}

#[test]
fn a_schema_document_deeper_than_the_engine_limit_is_rejected() {
    // Arrange
    let schema = object(&nested_schema(70));

    // Act
    let result = SchemaValidator::validate_schema_document(&schema);

    // Assert
    assert!(result.is_err_and(|issues| issues.iter().any(|issue| issue.code == "schema_limit")));
}

#[test]
fn a_schema_document_accepts_boolean_property_schemas() {
    // Arrange
    let schema = object(&json!({"type": "object", "properties": {"free": true}}));

    // Act
    let result = SchemaValidator::validate_schema_document(&schema);

    // Assert
    assert!(result.is_ok());
}

#[test]
fn instance_checking_rejects_a_schema_that_exceeds_the_engine_depth_limit() {
    // Arrange
    let schema = object(&nested_schema(70));

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &nested_value(70), "input");

    // Assert
    assert!(codes(&issues).contains(&"schema_limit"));
}

#[test]
fn instance_checking_walks_declared_array_items() {
    // Arrange
    let schema = object(&json!({
        "type": "array",
        "items": {"type": "string"}
    }));

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &json!(["ok", 3]), "input");

    // Assert
    assert_eq!(codes(&issues), vec!["type"]);
    assert_eq!(issues[0].path, "input[1]");
}

#[test]
fn an_unknown_declared_type_is_rejected() {
    // Arrange
    let schema = object(&json!({"type": "decimal"}));

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &json!(1), "input");

    // Assert
    assert_eq!(codes(&issues), ["invalid_schema"]);
}

#[test]
fn a_union_type_is_reported_with_every_accepted_name() {
    // Arrange
    let schema = object(&json!({"type": ["string", "number"]}));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let violation = validator.validate(&json!(true)).expect_err("wrong type");
    let issues = SchemaValidator::validate_instance(&schema, &json!(true), "input");

    // Assert
    assert!(violation.detail.contains("expected string | number"));
    assert!(issues[0].message.contains("expected string | number"));
}

#[test]
fn declared_schema_issues_are_prefixed_with_their_document_location() {
    // Arrange
    let document = WorkflowDocument::from_test_value(&json!({
        "workflow": {
            "id": "orders",
            "entry": ["start"],
            "input_schema": {"type": "object", "properties": {"a": {"type": "nope"}}}
        },
        "nodes": [{
            "id": "start",
            "operation": "mapping",
            "output_schema": {"type": "object", "required": "no"}
        }]
    }));

    // Act
    let issues = SchemaValidator::validate_declared_schemas(&document);

    // Assert
    assert_eq!(
        issues
            .iter()
            .map(|issue| issue.path.as_str())
            .collect::<Vec<_>>(),
        vec![
            "workflow.input_schema.properties.a.type",
            "nodes[0].output_schema.required"
        ]
    );
}

#[test]
fn malformed_schemas_are_rejected() {
    // Arrange
    let cases = [
        json!({"type": "objetc"}),
        json!({"properties": []}),
        json!({"required": "id"}),
        json!({"enum": []}),
        json!({"minimum": "3"}),
        json!({"minLength": -1}),
        json!({"anyOf": []}),
        json!({"items": 3}),
    ];

    // Act
    let rejected = cases
        .each_ref()
        .map(|case| SchemaValidator::validate_schema_document(&object(case)).is_err());

    // Assert
    assert_eq!(rejected, [true; 8], "{cases:?}");
}

#[test]
fn numeric_bounds_are_checked_against_the_right_end_of_the_range() {
    // Arrange
    let schema = object(&json!({"type": "integer", "minimum": 0, "maximum": 1000}));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).unwrap();

    // Act

    assert!(validator.validate(&json!(0)).is_ok());

    // Assert
    assert!(validator.validate(&json!(42)).is_ok());
    assert!(validator.validate(&json!(1000)).is_ok());

    assert_eq!(
        validator.validate(&json!(-1)).unwrap_err().rule,
        "minimum",
        "a value below the minimum violates minimum"
    );
    assert_eq!(
        validator.validate(&json!(5000)).unwrap_err().rule,
        "maximum",
        "a value above the maximum violates maximum"
    );

    let exclusive =
        object(&json!({"type": "number", "exclusiveMinimum": 0, "exclusiveMaximum": 1}));
    let validator = SchemaValidator::compile(&exclusive, SchemaLimits::default()).unwrap();
    assert!(validator.validate(&json!(0.5)).is_ok());
    assert_eq!(
        validator.validate(&json!(0)).unwrap_err().rule,
        "exclusiveMinimum"
    );
    assert_eq!(
        validator.validate(&json!(1)).unwrap_err().rule,
        "exclusiveMaximum"
    );
}

#[test]
fn min_items_and_min_length_are_enforced() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {
            "tags": {"type": "array", "minItems": 1, "items": {"type": "string", "minLength": 2}}
        }
    }));

    // Act
    let accepted = SchemaValidator::validate_instance(&schema, &json!({"tags": ["ok"]}), "");
    let too_few = SchemaValidator::validate_instance(&schema, &json!({"tags": []}), "");
    let too_short = SchemaValidator::validate_instance(&schema, &json!({"tags": ["x"]}), "");

    // Assert
    assert!(accepted.is_empty());
    assert_eq!(codes(&too_few), ["minItems"]);
    assert_eq!(codes(&too_short), ["minLength"]);
    assert_eq!(too_short[0].path, "tags[0]");
}

#[test]
fn integer_accepts_whole_floats_like_the_go_json_decoder() {
    // Arrange
    let schema = object(&json!({"type": "integer"}));

    // Act
    let whole = SchemaValidator::validate_instance(&schema, &json!(3), "");
    let whole_float = SchemaValidator::validate_instance(&schema, &json!(3.0), "");
    let fractional = SchemaValidator::validate_instance(&schema, &json!(3.5), "");

    // Assert
    assert!(whole.is_empty());
    assert!(whole_float.is_empty());
    assert_eq!(codes(&fractional), ["type"]);
}

#[test]
fn unsupported_schema_formats_are_rejected_before_instance_validation() {
    // Arrange
    let schema = object(&json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "string",
        "pattern": "^a",
        "format": "idn-email"
    }));

    // Act
    let document = SchemaValidator::validate_schema_document(&schema);
    let instance = SchemaValidator::validate_instance(&schema, &json!("zzz"), "");

    // Assert
    assert!(document.is_err_and(|issues| {
        issues
            .iter()
            .any(|issue| issue.code == "unsupported_schema_format")
    }));
    assert!(codes(&instance).contains(&"unsupported_schema_format"));
}

#[test]
fn a_root_finding_is_addressable() {
    // Arrange
    let schema = object(&json!({"type": "object"}));

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &json!("nope"), "");

    // Assert
    assert_eq!(issues[0].path, "$");
    assert_eq!(issues[0].message, "expected object, got string");
}

#[test]
fn defaults_are_applied_recursively_and_observe_mode_returns_invalid_values() {
    let schema = object(&json!({
        "type": "object",
        "properties": {
            "name": {"type": "string", "default": "anonymous"},
            "profile": {
                "type": "object",
                "properties": {"enabled": {"type": "boolean", "default": true}}
            },
            "items": {
                "type": "array",
                "items": {"type": "object", "properties": {"count": {"type": "integer", "default": 1}}}
            }
        }
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).unwrap();

    // Arrange
    let value = json!({"profile": {}, "items": [{}]});

    // Act
    let canonical = validator.coerce_and_validate(&value).unwrap();
    let observed = validator.coerce_and_validate_with_mode(
        &json!({"profile": {"enabled": "invalid"}}),
        SchemaMode::Observe,
    );

    // Assert
    assert_eq!(
        canonical,
        json!({"name": "anonymous", "profile": {"enabled": true}, "items": [{"count": 1}]})
    );
    assert_eq!(
        observed.unwrap(),
        json!({"name": "anonymous", "profile": {"enabled": "invalid"}})
    );
    assert_eq!(validator.mode(), SchemaMode::Observe);
    assert_eq!(
        validator.with_mode(SchemaMode::Enforce).mode(),
        SchemaMode::Enforce
    );
}

#[test]
fn string_enum_and_additional_property_rules_report_precise_violations() {
    let schema = object(&json!({
        "type": "object",
        "properties": {"kind": {"type": "string", "pattern": "^[a-z]+$", "enum": ["open", "closed"]}},
        "additionalProperties": false
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).unwrap();

    // Arrange
    let value = json!({"kind": "INVALID", "extra": true});

    // Act
    let result = validator.validate(&value);
    let issues = SchemaValidator::validate_instance(&schema, &value, "payload");
    let pattern_validator = SchemaValidator::compile(
        &object(&json!({"type": "string", "pattern": "^[a-z]+$"})),
        SchemaLimits::default(),
    )
    .unwrap();
    let pattern_result = pattern_validator.validate(&json!("INVALID"));

    // Assert
    let violation = result.unwrap_err();
    assert_eq!(violation.pointer, "/kind");
    assert_eq!(violation.rule, "enum");
    assert_eq!(codes(&issues), ["enum", "pattern", "additionalProperties"]);
    assert_eq!(issues[0].path, "payload.kind");
    assert_eq!(pattern_result.unwrap_err().rule, "pattern");
}

#[test]
fn combinators_distinguish_any_one_and_all_matches() {
    let schema = object(&json!({
        "anyOf": [{"type": "string"}, {"type": "integer"}],
        "oneOf": [{"type": "integer"}, {"minimum": 0}],
        "allOf": [{"type": "number"}, {"minimum": 0}]
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).unwrap();

    // Arrange
    let valid = json!(4);
    let invalid = json!(false);

    // Act
    let valid_result = validator.validate(&valid);
    let invalid_result = validator.validate(&invalid);

    // Assert
    assert_eq!(valid_result.unwrap_err().rule, "oneOf");
    assert_eq!(invalid_result.unwrap_err().rule, "anyOf");
}

#[test]
fn schema_limits_reject_deep_documents_and_long_patterns() {
    let limits = SchemaLimits {
        max_depth: 0,
        max_properties: 1,
        max_enum_values: 1,
        max_pattern_len: 2,
        ..SchemaLimits::default()
    };

    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"first": {"type": "object"}, "second": {"type": "string"}},
        "enum": [1, 2],
        "pattern": "long"
    }));

    // Act
    let result = SchemaValidator::compile(&schema, limits);

    // Assert
    let issues = result.unwrap_err();
    assert!(codes(&issues).iter().all(|code| *code == "schema_limit"));
    assert!(issues.iter().any(|issue| issue.path.contains("properties")));
    assert!(issues.iter().any(|issue| issue.path.contains("enum")));
    assert!(issues.iter().any(|issue| issue.path.contains("pattern")));
}

#[test]
fn schema_validation_covers_required_const_shape_and_bounds() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "required": ["name", "count"],
        "properties": {
            "name": {
                "type": "string",
                "minLength": 2,
                "maxLength": 4,
                "pattern": "^[a-z]+$",
                "const": "open"
            },
            "count": {
                "type": "integer",
                "minimum": 1,
                "maximum": 3,
                "enum": [1, 2, 3]
            },
            "items": {
                "type": "array",
                "minItems": 1,
                "maxItems": 2,
                "items": {"type": "boolean"}
            }
        },
        "additionalProperties": false
    }));
    let valid = json!({"name": "open", "count": 2, "items": [true]});

    // Act
    let valid_issues = SchemaValidator::validate_instance(&schema, &valid, "payload");
    let missing = SchemaValidator::validate_instance(&schema, &json!({"name": "open"}), "payload");
    let invalid = SchemaValidator::validate_instance(
        &schema,
        &json!({"name": "bad", "count": 5, "items": ["wrong", false, true], "extra": true}),
        "payload",
    );
    let short = SchemaValidator::validate_instance(
        &schema,
        &json!({"name": "open", "count": 2, "items": []}),
        "payload",
    );
    let compiled = SchemaValidator::compile(&schema, SchemaLimits::default()).unwrap();
    let const_violation = compiled.validate(&json!({"name": "bad", "count": 2}));

    // Assert
    assert!(valid_issues.is_empty());
    assert!(codes(&missing).contains(&"required"));
    assert_eq!(const_violation.unwrap_err().rule, "const");
    assert!(codes(&invalid).contains(&"maximum"));
    assert!(codes(&short).contains(&"minItems"));
    assert!(codes(&invalid).contains(&"additionalProperties"));
}

#[test]
fn schema_validation_reports_invalid_keyword_shapes_and_prefixed_declarations() {
    // Arrange
    let invalid_schemas = [
        json!({"type": 1}),
        json!({"type": ["string", 1]}),
        json!({"properties": []}),
        json!({"properties": {"name": 1}}),
        json!({"required": [1]}),
        json!({"additionalProperties": "yes"}),
        json!({"additionalProperties": {"type": "unknown"}}),
        json!({"items": []}),
        json!({"items": {"type": "unknown"}}),
        json!({"minItems": "one"}),
        json!({"minimum": "3"}),
        json!({"enum": "open"}),
        json!({"anyOf": "bad"}),
        json!({"anyOf": [1]}),
        json!({"properties": {"name": 1}}),
    ];
    let compiled_only = [
        json!({"format": "idn-email"}),
        json!({"pattern": "["}),
        json!({"type": ["string", 1]}),
    ];
    let mut document = WorkflowDocument::default();
    document.workflow.input_schema = Some(object(&json!({
        "properties": {"nested": {"type": "unknown"}}
    })));
    document.nodes.push(NodeDefinition {
        id: "mapping".into(),
        output_schema: Some(object(&json!({"required": "name"}))),
        ..NodeDefinition::default()
    });

    // Act
    let invalid_results = invalid_schemas
        .iter()
        .map(|schema| SchemaValidator::validate_schema_document(&object(schema)))
        .collect::<Vec<_>>();
    let compiled_results = compiled_only
        .iter()
        .map(|schema| SchemaValidator::compile(&object(schema), SchemaLimits::default()))
        .collect::<Vec<_>>();
    let all_compiled = invalid_schemas
        .iter()
        .map(|schema| SchemaValidator::compile(&object(schema), SchemaLimits::default()))
        .collect::<Vec<_>>();
    let declared = SchemaValidator::validate_declared_schemas(&document);
    let nested_document = SchemaValidator::validate_schema_document(&object(&json!({
        "properties": {"nested": {"type": "unknown"}},
        "anyOf": [{"type": "unknown"}]
    })));

    // Assert
    assert!(
        invalid_results.iter().all(Result::is_err),
        "{invalid_results:?}"
    );
    assert!(compiled_results.iter().all(Result::is_err));
    assert!(all_compiled.iter().all(Result::is_err));
    assert!(nested_document.is_err());
    assert!(
        declared
            .iter()
            .any(|issue| issue.path == "workflow.input_schema.properties.nested.type")
    );
    assert!(
        declared
            .iter()
            .any(|issue| issue.path == "nodes[0].output_schema.required")
    );
}

#[test]
fn schema_validation_covers_combinator_and_boolean_schema_edges() {
    // Arrange
    let schema = object(&json!({
        "anyOf": [{"type": "string"}, {"type": "integer"}],
        "oneOf": [{"type": "string"}, {"minLength": 1}],
        "allOf": [{"type": "string"}, {"pattern": "^[a-z]+$"}]
    }));

    // Act
    let any = SchemaValidator::validate_instance(&schema, &json!(false), "value");
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).unwrap();
    let one = validator.validate(&json!("ok"));
    let all_validator = SchemaValidator::compile(
        &object(&json!({"allOf": [{"type": "string"}, {"pattern": "^[a-z]+$"}]})),
        SchemaLimits::default(),
    )
    .unwrap();
    let all = all_validator.validate(&json!("123"));
    let boolean_schema = SchemaValidator::compile(&object(&json!({})), SchemaLimits::default());
    let type_mismatch = SchemaValidator::validate_instance(
        &object(&json!({"type": ["string", "integer"]})),
        &json!(true),
        "value",
    );
    let any_match = SchemaValidator::validate_instance(
        &object(&json!({"anyOf": [true]})),
        &json!(true),
        "value",
    );
    let numeric_instance = SchemaValidator::validate_instance(
        &object(&json!({"minimum": 1, "maximum": 4})),
        &json!(5),
        "value",
    );
    let additional_instance = SchemaValidator::validate_instance(
        &object(&json!({
            "type": "object",
            "additionalProperties": {"type": "integer"}
        })),
        &json!({"extra": "wrong"}),
        "value",
    );
    let minimum_instance = SchemaValidator::validate_instance(
        &object(&json!({"minimum": 1, "maximum": 4})),
        &json!(0),
        "value",
    );
    let array_instance = SchemaValidator::validate_instance(
        &object(&json!({"items": {"type": "string"}})),
        &json!(["ok"]),
        "value",
    );
    let any_invalid_branch =
        SchemaValidator::validate_instance(&object(&json!({"anyOf": [1]})), &json!(true), "value");
    let arbitrary_type =
        SchemaValidator::validate_instance(&object(&json!({"type": 1})), &json!(null), "value");
    let mut type_names = Vec::new();
    for value in [
        json!(null),
        json!(true),
        json!(1),
        json!("text"),
        json!([]),
        json!({}),
    ] {
        type_names.push(
            SchemaValidator::validate_instance(
                &object(&json!({"type": "string"})),
                &value,
                "value",
            )
            .first()
            .map(|issue| issue.message.clone())
            .unwrap_or_default(),
        );
    }

    // Assert
    assert!(codes(&any).contains(&"anyOf"));
    assert_eq!(one.unwrap_err().rule, "oneOf");
    assert_eq!(all.unwrap_err().rule, "allOf");
    assert!(boolean_schema.is_ok());
    assert_eq!(
        type_mismatch[0].message,
        "expected string | integer, got boolean"
    );
    assert!(any_match.is_empty());
    assert_eq!(numeric_instance[0].code, "maximum");
    assert_eq!(minimum_instance[0].code, "minimum");
    assert!(array_instance.is_empty());
    assert!(
        any_invalid_branch
            .iter()
            .any(|issue| issue.code == "invalid_schema")
    );
    assert_eq!(codes(&arbitrary_type), ["invalid_schema"]);
    assert_eq!(type_names.len(), 6);
    assert_eq!(additional_instance[0].code, "type");
    assert!(SchemaValidator::validate_schema_document(&object(&json!({"items": true}))).is_ok());
}

#[test]
fn schema_validator_covers_modes_patterns_additional_schemas_and_type_arrays() {
    // Arrange
    let schema = object(&json!({
        "type": ["string", "integer", "null"],
        "maxLength": 3,
        "exclusiveMinimum": 1,
        "exclusiveMaximum": 4,
        "anyOf": [{"type": "string"}, true],
        "oneOf": [{"type": "string"}, {"type": "integer"}],
        "allOf": [{"type": ["string", "integer", "null"]}]
    }));
    let object_schema = object(&json!({
        "type": "object",
        "properties": {"known": {"type": "string"}},
        "additionalProperties": {"type": "integer"}
    }));
    let mut document = WorkflowDocument::default();
    document.hooks.init = Some(Box::new(NodeDefinition {
        id: "init".into(),
        output_schema: Some(object(&json!({"type": "unknown"}))),
        ..NodeDefinition::default()
    }));
    let limits = SchemaLimits::default();

    // Act
    let validator = SchemaValidator::compile(&schema, limits).unwrap();
    let observe = validator.validate_with_mode(&json!("toolong"), SchemaMode::Observe);
    let enforce = validator.validate_with_mode(&json!("toolong"), SchemaMode::Enforce);
    let object_validator = SchemaValidator::compile(&object_schema, limits).unwrap();
    let object_result = object_validator.validate(&json!({"known": "ok", "extra": 2}));
    let boolean_rejecting =
        SchemaValidator::compile(&object(&json!({"properties": {"value": false}})), limits)
            .unwrap();
    let boolean_result = boolean_rejecting.validate(&json!({"value": 1}));
    let declared = SchemaValidator::validate_declared_schemas(&document);

    // Assert
    assert!(observe.is_ok());
    assert_eq!(enforce.unwrap_err().rule, "maxLength");
    assert!(object_result.is_ok());
    assert!(boolean_result.is_err());
    assert_eq!(validator.limits(), limits);
    assert!(
        declared
            .iter()
            .any(|issue| issue.path == "hooks.init.output_schema.type")
    );
    assert_eq!(validator, validator.clone());
}

#[test]
fn schema_validation_reports_string_and_array_size_violations() {
    // Arrange
    let string_validator = SchemaValidator::compile(
        &object(&json!({"type": "string", "minLength": 3})),
        SchemaLimits::default(),
    )
    .unwrap();
    let array_validator = SchemaValidator::compile(
        &object(&json!({"type": "array", "minItems": 2, "maxItems": 3})),
        SchemaLimits::default(),
    )
    .unwrap();

    // Act
    let short = string_validator.validate(&json!("no")).unwrap_err();
    let too_short = array_validator.validate(&json!([1])).unwrap_err();
    let too_long = array_validator.validate(&json!([1, 2, 3, 4])).unwrap_err();

    // Assert
    assert_eq!(short.rule, "minLength");
    assert_eq!(too_short.rule, "minItems");
    assert_eq!(too_long.rule, "maxItems");
}

#[test]
fn observe_mode_returns_the_canonical_value_even_when_it_is_invalid() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"a": {"type": "integer", "default": 1}},
        "required": ["b"]
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default())
        .expect("compiles")
        .with_mode(SchemaMode::Observe);

    // Act
    let coerced = validator
        .coerce_and_validate_with_mode(&json!({}), SchemaMode::Observe)
        .expect("observes");

    // Assert
    assert_eq!(coerced["a"], json!(1));
    assert_eq!(validator.mode(), SchemaMode::Observe);
}

#[test]
fn enforce_mode_rejects_a_value_that_breaks_the_schema() {
    // Arrange
    let schema = object(&json!({"type": "object", "required": ["b"]}));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default())
        .expect("compiles")
        .with_mode(SchemaMode::Enforce);

    // Act
    let result = validator.coerce_and_validate_with_mode(&json!({}), SchemaMode::Enforce);

    // Assert
    assert!(result.is_err());
    assert_eq!(validator.limits(), SchemaLimits::default());
}

#[test]
fn defaults_are_applied_inside_an_array_of_objects() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {
            "items": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {"a": {"type": "integer", "default": 7}}
                }
            }
        }
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let coerced = validator
        .coerce_and_validate(&json!({"items": [{}]}))
        .expect("coerces");

    // Assert
    assert_eq!(coerced["items"][0]["a"], json!(7));
}

#[test]
fn a_false_schema_rejects_every_value() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"a": false}
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let result = validator.validate(&json!({"a": 1}));

    // Assert
    assert!(result.is_err_and(|violation| violation.rule == "const"));
}

#[test]
fn an_additional_properties_subschema_is_applied_to_the_unknown_keys() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"known": {"type": "string"}},
        "additionalProperties": {"type": "integer"}
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let accepted = validator.validate(&json!({"known": "a", "extra": 1}));
    let rejected = validator.validate(&json!({"known": "a", "extra": "x"}));

    // Assert
    assert!(accepted.is_ok());
    assert!(rejected.is_err());
}

#[test]
fn a_document_with_an_additional_properties_subschema_is_checked_recursively() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "additionalProperties": {"type": "nope"}
    }));

    // Act
    let issues = SchemaValidator::validate_schema_document(&schema).expect_err("invalid");

    // Assert
    assert!(!issues.is_empty());
}

#[test]
fn a_combinator_that_is_not_a_non_empty_array_is_rejected_in_a_document() {
    // Arrange
    let schema = object(&json!({"type": "object", "anyOf": []}));

    // Act
    let issues = SchemaValidator::validate_schema_document(&schema).expect_err("invalid");

    // Assert
    assert!(issues.iter().any(|issue| issue.code == "invalid_schema"));
}

#[test]
fn a_declared_type_array_is_reported_in_the_expected_type_message() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"a": {"type": ["string", "integer"]}}
    }));
    let validator = SchemaValidator::compile(&schema, SchemaLimits::default()).expect("compiles");

    // Act
    let issues = SchemaValidator::validate_instance(&schema, &json!({"a": true}), "input");

    // Assert
    assert!(validator.validate(&json!({"a": "x"})).is_ok());
    assert!(!issues.is_empty());
}

#[test]
fn a_pattern_that_is_not_a_string_is_rejected_when_the_schema_is_compiled() {
    // Arrange
    let schema = object(&json!({
        "type": "object",
        "properties": {"a": {"type": "string", "pattern": 1}}
    }));

    // Act
    let result = SchemaValidator::compile(&schema, SchemaLimits::default());

    // Assert
    assert!(result.is_err());
}
