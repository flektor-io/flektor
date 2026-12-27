//! Neutral JSON Schema profile used by workflow validation and data-validation connectors.

mod evaluation;
mod identity;
mod issue;
mod model;
mod shape;
mod size;
mod validator;

pub use issue::{SchemaIssue, SchemaIssueCollector};
pub use model::{
    MAX_INSTANCE_BYTES, MAX_REF_DEPTH, MAX_SCHEMA_BYTES, MAX_SCHEMA_DEPTH, MAX_SCHEMA_ERRORS,
    MAX_VALIDATION_STEPS, SchemaLimits, SchemaMode, SchemaValidationError, SchemaValidationReport,
    SchemaValidator, SchemaViolation,
};
pub use validator::{SchemaInstance, SchemaShape};

/// Internal schema identity helpers shared with the Host's execution pin planner.
#[doc(hidden)]
pub mod internal {
    pub use super::identity::{accepts_all, compatibility_digest};
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, from_str, json};

    use super::evaluation::SchemaFormat;
    use super::internal::compatibility_digest;
    use super::{SchemaLimits, SchemaShape, SchemaValidationError, SchemaValidator};

    #[test]
    fn compatibility_digest_canonicalizes_schema_object_keys() {
        // Arrange
        let first = json!({"properties": {"a": {"type": "string"}, "b": {"type": "integer"}}});
        let second = json!({"properties": {"b": {"type": "integer"}, "a": {"type": "string"}}});
        let first = first.as_object().expect("first schema");
        let second = second.as_object().expect("second schema");

        // Act
        let first_digest = compatibility_digest(first).expect("digest");
        let second_digest = compatibility_digest(second).expect("digest");

        // Assert
        assert_eq!(first_digest, second_digest);
        assert!(first_digest.starts_with("sha256:flektor-json-schema-v2:"));
    }

    #[test]
    fn allowed_keyword_list_is_exactly_the_documented_profile_v2_set() {
        // Arrange
        let expected = [
            "$schema",
            "$defs",
            "$ref",
            "type",
            "properties",
            "patternProperties",
            "propertyNames",
            "required",
            "dependentRequired",
            "additionalProperties",
            "items",
            "prefixItems",
            "contains",
            "minContains",
            "maxContains",
            "minItems",
            "maxItems",
            "uniqueItems",
            "enum",
            "const",
            "not",
            "minimum",
            "maximum",
            "exclusiveMinimum",
            "exclusiveMaximum",
            "multipleOf",
            "minLength",
            "maxLength",
            "pattern",
            "format",
            "contentEncoding",
            "minProperties",
            "maxProperties",
            "if",
            "then",
            "else",
            "oneOf",
            "anyOf",
            "allOf",
            "default",
            "x-flektor-classification",
        ];

        // Act
        let allowed = SchemaShape::allowed_keywords();

        // Assert
        assert_eq!(allowed, &expected);
    }

    #[test]
    fn unsupported_keyword_is_rejected_with_the_stable_code() {
        // Arrange
        let schema: Map<String, Value> = json!({"format": "idn-email"})
            .as_object()
            .cloned()
            .expect("schema object");

        // Act
        let result = SchemaValidator::compile(&schema, SchemaLimits::default());

        // Assert
        let issues = result.expect_err("unsupported keyword must fail");
        assert_eq!(issues[0].code, "unsupported_schema_format");
    }

    #[test]
    fn classification_keyword_is_validated_as_profile_metadata() {
        // Arrange
        let valid = json!({
            "type":"object",
            "properties":{"email":{"type":"string", "x-flektor-classification":"personal"}}
        });
        let invalid = json!({
            "type":"object",
            "properties":{"email":{"type":"string", "x-flektor-classification":true}}
        });

        // Act
        let compiled = SchemaValidator::compile_value(&valid, SchemaLimits::default());
        let issues = SchemaValidator::compile_value(&invalid, SchemaLimits::default())
            .expect_err("classification labels must be strings");

        // Assert
        assert!(compiled.is_ok());
        assert_eq!(issues[0].code, "invalid_schema");
        assert!(issues[0].pointer.ends_with("x-flektor-classification"));
    }

    #[test]
    fn official_suite_subset_passes_for_supported_keywords() {
        // Arrange
        let groups: Vec<Value> = from_str(include_str!(
            "../../../tests/suite/draft2020-12/profile.json"
        ))
        .expect("official suite subset is valid JSON");

        // Act
        let outcomes = groups
            .iter()
            .flat_map(|group| {
                let schema = group["schema"]
                    .as_object()
                    .expect("official group has a schema object");
                let validator = SchemaValidator::compile(schema, SchemaLimits::default())
                    .unwrap_or_else(|issues| {
                        panic!(
                            "schema group {} failed to compile: {issues:?}",
                            group["description"]
                        )
                    });
                group["tests"]
                    .as_array()
                    .expect("official group has test cases")
                    .iter()
                    .map(move |case| {
                        (
                            group["description"].as_str().unwrap_or_default(),
                            case["description"].as_str().unwrap_or_default(),
                            validator.validate(&case["data"]).is_ok(),
                            case["valid"].as_bool().unwrap_or(false),
                        )
                    })
            })
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(groups.len(), 20);
        assert_eq!(outcomes.len(), 91);
        for (group, case, actual, expected) in outcomes {
            assert_eq!(actual, expected, "{group}: {case}");
        }
    }

    #[test]
    fn invalid_pattern_keeps_the_profile_diagnostic() {
        // Arrange
        let schema = json!({"pattern": "["});

        // Act
        let issues = SchemaValidator::compile_value(&schema, SchemaLimits::default())
            .expect_err("invalid pattern must fail compilation");

        // Assert
        assert_eq!(issues[0].pointer, "pattern");
        assert_eq!(issues[0].code, "invalid_schema");
        assert_eq!(
            issues[0].message,
            "pattern is not a valid regular expression"
        );
    }

    #[test]
    fn regex_lite_rejects_unicode_property_escape_with_profile_diagnostic() {
        // Arrange
        let schema = json!({"pattern": "\\p{Letter}"});

        // Act
        let issues = SchemaValidator::compile_value(&schema, SchemaLimits::default())
            .expect_err("Unicode property escape is outside the bounded profile");

        // Assert
        assert_eq!(issues[0].code, "invalid_schema");
        assert_eq!(issues[0].pointer, "pattern");
    }

    #[test]
    fn pathological_repetition_pattern_rejects_a_long_non_match() {
        // Arrange
        let schema = json!({"pattern": "^(a|aa)+$"});
        let validator =
            SchemaValidator::compile_value(&schema, SchemaLimits::default()).expect("compiles");
        let input = Value::String(format!("{}!", "a".repeat(12_000)));

        // Act
        let result = validator.validate(&input);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn unsupported_profile_cases_excluding_supported_formats_are_rejected() {
        // Arrange
        let groups: Vec<Value> = from_str(include_str!(
            "../../../tests/suite/draft2020-12/unsupported.json"
        ))
        .expect("official unsupported-keyword subset is valid JSON");

        // Act
        let outcomes = groups
            .iter()
            .filter(|group| {
                group["schema"]["format"]
                    .as_str()
                    .is_none_or(|format| !SchemaFormat::supports(format))
            })
            .map(|group| {
                let schema = group["schema"]
                    .as_object()
                    .expect("official group has a schema object");
                let issues = SchemaValidator::compile(schema, SchemaLimits::default())
                    .expect_err("unsupported profile feature must prevent compilation");
                (
                    group["description"].as_str().unwrap_or_default(),
                    issues.iter().any(|issue| {
                        matches!(
                            issue.code.as_str(),
                            "unsupported_schema_keyword"
                                | "unsupported_schema_format"
                                | "unsupported_schema_ref"
                        )
                    }),
                )
            })
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(outcomes.len(), 1);
        for (description, rejected) in outcomes {
            assert!(rejected, "{description} was not rejected as unsupported");
        }
    }

    #[test]
    fn flektor_profile_v2_keyword_corpus_matches_expected_results() {
        // Arrange
        let groups: Vec<Value> = from_str(include_str!(
            "../../../tests/suite/flektor-profile-v2/cases.json"
        ))
        .expect("profile v2 cases are valid JSON");

        // Act
        let outcomes = groups
            .iter()
            .flat_map(|group| {
                let schema = group["schema"]
                    .as_object()
                    .expect("profile group has a schema object");
                let validator = SchemaValidator::compile(schema, SchemaLimits::default())
                    .unwrap_or_else(|issues| {
                        panic!("{} failed to compile: {issues:?}", group["keyword"])
                    });
                group["tests"]
                    .as_array()
                    .expect("profile group has cases")
                    .iter()
                    .map(move |case| {
                        (
                            group["keyword"].as_str().unwrap_or_default(),
                            case["data"].clone(),
                            validator.validate(&case["data"]).is_ok(),
                            case["valid"].as_bool().unwrap_or(false),
                        )
                    })
            })
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(groups.len(), 22);
        for (keyword, data, actual, expected) in outcomes {
            assert_eq!(actual, expected, "{keyword}: {data}");
        }
    }

    #[test]
    fn email_format_enforces_local_label_and_address_byte_limits() {
        let validator = SchemaValidator::compile_value(
            &json!({"type":"string", "format":"email"}),
            SchemaLimits::default(),
        )
        .expect("email schema compiles");
        let local = "l".repeat(64);
        let max_domain = format!("{}.{}.{}", "a".repeat(63), "b".repeat(63), "c".repeat(61));
        let max_email = format!("{local}@{max_domain}");
        let oversized_domain = format!("{}.{}.{}", "a".repeat(63), "b".repeat(63), "c".repeat(62));
        let oversized_email = format!("{local}@{oversized_domain}");
        let oversized_label = format!("a@{}.test", "b".repeat(64));
        let oversized_local = format!("{}@example.test", "l".repeat(65));

        assert_eq!(max_email.len(), 254);
        assert!(validator.validate(&json!(max_email)).is_ok());
        assert_eq!(oversized_email.len(), 255);
        assert!(validator.validate(&json!(oversized_email)).is_err());
        assert!(validator.validate(&json!(oversized_label)).is_err());
        assert!(validator.validate(&json!(oversized_local)).is_err());
    }

    #[test]
    fn pointer_stack_preserves_nested_and_escaped_violation_paths() {
        let validator = SchemaValidator::compile_value(
            &json!({
                "properties": {
                    "items": {
                        "items": {
                            "properties": {
                                "x~/y": {"type": "integer"}
                            }
                        }
                    }
                }
            }),
            SchemaLimits::default(),
        )
        .expect("schema compiles");

        let violation = validator
            .validate(&json!({"items": [{"x~/y": "not an integer"}]}))
            .expect_err("wrong nested value is rejected");

        assert_eq!(violation.pointer, "/items/0/x~0~1y");
    }

    #[test]
    fn numeric_schema_equality_matches_json_number_semantics() {
        // Arrange
        let unique_schema = json!({"uniqueItems": true});
        let unique_validator =
            SchemaValidator::compile_value(&unique_schema, SchemaLimits::default())
                .expect("unique schema compiles");
        let numerically_equal_values = json!([{"value": 1}, {"value": 1.0}]);
        let distinct_large_values = json!([9007199254740993_u64, 9007199254740992.0]);
        let const_validator =
            SchemaValidator::compile_value(&json!({"const": 1.0}), SchemaLimits::default())
                .expect("const schema compiles");

        // Act
        let duplicate_report = unique_validator
            .validate_report(&numerically_equal_values)
            .expect("duplicate values validate");
        let distinct_report = unique_validator
            .validate_report(&distinct_large_values)
            .expect("large values validate");
        let const_report = const_validator
            .validate_report(&json!(1))
            .expect("const value validates");

        // Assert
        assert_eq!(duplicate_report.violations[0].rule, "uniqueItems");
        assert!(distinct_report.is_valid());
        assert!(const_report.is_valid());
    }

    #[test]
    fn unique_items_buckets_duplicates_at_the_first_and_last_positions() {
        let validator =
            SchemaValidator::compile_value(&json!({"uniqueItems": true}), SchemaLimits::default())
                .expect("unique schema compiles");

        for values in [
            json!(["same", "same", "other"]),
            json!(["same", "other", "same"]),
        ] {
            let error = validator
                .validate(&values)
                .expect_err("duplicate is rejected");
            assert_eq!(error.rule, "uniqueItems");
        }
    }

    #[test]
    fn unique_items_buckets_nested_objects_without_key_order_assumptions() {
        let validator =
            SchemaValidator::compile_value(&json!({"uniqueItems": true}), SchemaLimits::default())
                .expect("unique schema compiles");
        let values = json!([
            {"outer": {"b": [1.0, {"right": true, "left": null}], "a": "value"}},
            {"a": "value", "outer": {"a": "unused", "b": [1, {"left": null, "right": true}]}}
        ]);
        let equal_values = json!([
            {"outer": {"b": [1.0, {"right": true, "left": null}], "a": "value"}},
            {"outer": {"b": [1, {"left": null, "right": true}], "a": "value"}}
        ]);

        let distinct_report = validator
            .validate_report(&values)
            .expect("different nested values validate");
        let equal_error = validator
            .validate(&equal_values)
            .expect_err("equal nested values are duplicates");

        assert!(distinct_report.is_valid());
        assert_eq!(equal_error.rule, "uniqueItems");
    }

    #[test]
    fn unique_items_accepts_large_integer_near_misses() {
        let validator =
            SchemaValidator::compile_value(&json!({"uniqueItems": true}), SchemaLimits::default())
                .expect("unique schema compiles");
        let values = json!([9_007_199_254_740_992_i64, 9_007_199_254_740_993_i64]);

        let report = validator
            .validate_report(&values)
            .expect("large integer comparison completes");

        assert!(report.is_valid());
    }

    #[test]
    fn unique_items_validates_five_thousand_distinct_values_with_the_default_budget() {
        let validator =
            SchemaValidator::compile_value(&json!({"uniqueItems": true}), SchemaLimits::default())
                .expect("unique schema compiles");
        let values = Value::Array(
            (0..5_000)
                .map(|index| json!({"id": index, "tag": format!("item-{index}")}))
                .collect(),
        );

        let report = validator
            .validate_report(&values)
            .expect("unique items fit the default validation budget");

        assert!(report.is_valid());
    }

    #[test]
    fn pattern_index_keeps_the_first_compiled_pattern_position() {
        let validator = SchemaValidator::compile_value(
            &json!({
                "properties": {
                    "first": {"pattern": "^shared$"},
                    "second": {"pattern": "^shared$"}
                }
            }),
            SchemaLimits::default(),
        )
        .expect("schema compiles");
        let first_index = validator
            .patterns
            .iter()
            .position(|(pattern, _)| pattern == "^shared$")
            .expect("compiled pattern exists");

        assert_eq!(validator.pattern_index.get("^shared$"), Some(&first_index));
    }

    #[test]
    fn unsupported_reference_syntax_and_missing_target_are_rejected_stably() {
        // Arrange
        let remote = json!({"$ref": "https://example.test/schema.json"});
        let missing = json!({"$ref": "#/$defs/missing"});
        let recursive = json!({
            "$defs": {
                "node": {
                    "type": "object",
                    "required": ["value"],
                    "properties": {
                        "value": {"type": "string"},
                        "next": {"oneOf": [{"type": "null"}, {"$ref": "#/$defs/node"}]}
                    }
                }
            },
            "$ref": "#/$defs/node"
        });

        // Act
        let remote_result = SchemaValidator::compile_value(&remote, SchemaLimits::default());
        let missing_result = SchemaValidator::compile_value(&missing, SchemaLimits::default());
        let limits = SchemaLimits::default();
        let recursive_result = SchemaValidator::compile_value(&recursive, limits);

        // Assert
        assert_eq!(
            remote_result.expect_err("remote ref rejected")[0].code,
            "unsupported_schema_ref"
        );
        assert_eq!(
            missing_result.expect_err("missing ref rejected")[0].code,
            "invalid_schema_ref"
        );
        let validator = recursive_result.expect("bounded recursive references compile");
        assert!(
            validator
                .validate(&json!({"value": "leaf", "next": null}))
                .is_ok()
        );

        let mut deeply_nested = json!({"value": "leaf", "next": null});
        for _ in 0..=limits.max_ref_depth {
            deeply_nested = json!({"value": "nested", "next": deeply_nested});
        }
        assert!(validator.validate(&deeply_nested).is_err());
    }

    #[test]
    fn content_encoding_is_accepted_as_non_validation_metadata() {
        let validator = SchemaValidator::compile_value(
            &json!({"type": "string", "contentEncoding": "base64"}),
            SchemaLimits::default(),
        )
        .expect("content encoding annotation compiles");

        assert!(validator.validate(&json!("not base64")).is_ok());
    }

    #[test]
    fn validation_report_caps_diagnostics_and_marks_truncation() {
        // Arrange
        let schema = json!({"required": ["a", "b", "c"]});
        let limits = SchemaLimits {
            max_errors: 1,
            ..SchemaLimits::default()
        };
        let validator = SchemaValidator::compile_value(&schema, limits).expect("compiles");

        // Act
        let report = validator.validate_report(&json!({})).expect("validates");

        // Assert
        assert_eq!(report.violations.len(), 1);
        assert!(report.truncated);
        assert!(!report.is_valid());
    }

    #[test]
    fn validation_checks_control_during_long_instance_traversals() {
        // Arrange
        let schema = json!({"items": true});
        let value = Value::Array(vec![json!(1); 128]);
        let validator =
            SchemaValidator::compile_value(&schema, SchemaLimits::default()).expect("compiles");
        let mut checks = 0;
        let mut control = || {
            checks += 1;
            if checks > 1 {
                Err(SchemaValidationError::Cancelled)
            } else {
                Ok(())
            }
        };

        // Act
        let result = validator.validate_report_with_control(&value, &mut control);

        // Assert
        assert_eq!(result, Err(SchemaValidationError::Cancelled));
        assert_eq!(checks, 2);
    }

    #[test]
    fn schema_and_reference_limits_fail_before_validation() {
        // Arrange
        let schema = json!({"type": "string"});
        let schema_limited = SchemaLimits {
            max_schema_bytes: 1,
            ..SchemaLimits::default()
        };
        let reference_limited = SchemaLimits {
            max_ref_depth: 1,
            ..SchemaLimits::default()
        };
        let reference_schema = json!({
            "$defs": {
                "first": {"$ref": "#/$defs/second"},
                "second": {"type": "string"}
            },
            "$ref": "#/$defs/first"
        });

        // Act
        let schema_result = SchemaValidator::compile_value(&schema, schema_limited);
        let reference_result = SchemaValidator::compile_value(&reference_schema, reference_limited);

        // Assert
        assert_eq!(
            schema_result.expect_err("schema byte limit")[0].code,
            "schema_limit"
        );
        assert_eq!(
            reference_result.expect_err("reference depth limit")[0].code,
            "schema_limit"
        );
    }
}
