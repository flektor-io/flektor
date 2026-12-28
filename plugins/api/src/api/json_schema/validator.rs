use std::collections::HashMap;

use regex_lite::Regex;
use serde_json::{Map, Value};

use super::evaluation::{ProfileValidationRun, SchemaFormat};
use super::shape::SchemaPath;
use super::size::BoundedJsonSize;
use super::{
    SchemaIssue, SchemaIssueCollector, SchemaLimits, SchemaMode, SchemaValidationError,
    SchemaValidationReport, SchemaValidator, SchemaViolation,
};

/// Checks schema-document structure and the supported keyword profile.
pub struct SchemaShape;

/// Validates JSON instances against a schema document without compiling runtime state.
pub struct SchemaInstance;

const TYPES: [&str; 7] = [
    "object", "array", "string", "number", "integer", "boolean", "null",
];

impl PartialEq for SchemaValidator {
    fn eq(&self, other: &Self) -> bool {
        self.compiled == other.compiled
            && self.limits == other.limits
            && self.mode == other.mode
            && self
                .patterns
                .iter()
                .map(|(pattern, _)| pattern.as_str())
                .eq(other.patterns.iter().map(|(pattern, _)| pattern.as_str()))
    }
}

impl SchemaValidator {
    /// Compiles a schema object and rejects unsupported keywords or invalid constraints.
    pub fn compile(
        schema: &Map<String, Value>,
        limits: SchemaLimits,
    ) -> Result<Self, Vec<SchemaIssue>> {
        let compiled_value = Value::Object(schema.clone());
        if BoundedJsonSize::measure(&compiled_value, limits.max_schema_bytes).is_err() {
            let mut collector = SchemaIssueCollector::new();
            collector.error("schema", "schema_limit", "schema exceeds max_schema_bytes");
            return Err(collector.into_issues());
        }
        Self::compile_owned(compiled_value, limits)
    }

    /// Compiles an object or boolean schema in the supported Flektor profile.
    pub fn compile_value(schema: &Value, limits: SchemaLimits) -> Result<Self, Vec<SchemaIssue>> {
        if BoundedJsonSize::measure(schema, limits.max_schema_bytes).is_err() {
            let mut collector = SchemaIssueCollector::new();
            collector.error("schema", "schema_limit", "schema exceeds max_schema_bytes");
            return Err(collector.into_issues());
        }
        Self::compile_owned(schema.clone(), limits)
    }

    fn compile_owned(
        compiled_value: Value,
        limits: SchemaLimits,
    ) -> Result<Self, Vec<SchemaIssue>> {
        let mut collector = SchemaIssueCollector::with_limit(limits.max_errors);
        let mut patterns = Vec::new();

        SchemaValidator::compile_schema(
            &compiled_value,
            "",
            0,
            limits,
            &mut patterns,
            &mut collector,
        );

        if !collector.is_empty() {
            return Err(collector.into_issues());
        }

        let mut pattern_index = HashMap::with_capacity(patterns.len());
        for (index, (pattern, _)) in patterns.iter().enumerate() {
            pattern_index.entry(pattern.clone()).or_insert(index);
        }

        SchemaShape::check_reference_graph(&compiled_value, limits, &mut collector);
        if !collector.is_empty() {
            return Err(collector.into_issues());
        }

        Ok(Self {
            compiled: compiled_value,
            limits,
            mode: SchemaMode::default(),
            patterns,
            pattern_index,
        })
    }

    /// Returns the validator's default or configured observation mode.
    pub fn mode(&self) -> SchemaMode {
        self.mode
    }

    /// Returns this validator with an explicit mode for callers that retain it.
    pub fn with_mode(mut self, mode: SchemaMode) -> Self {
        self.mode = mode;
        self
    }

    /// Returns the resource bounds used when this validator was compiled.
    pub fn limits(&self) -> SchemaLimits {
        self.limits
    }

    /// Applies object defaults and validates the resulting canonical value.
    pub fn coerce_and_validate(&self, value: &Value) -> Result<Value, SchemaViolation> {
        let mut canonical = value.clone();
        SchemaValidator::apply_defaults(&self.compiled, &mut canonical);

        self.validate(&canonical)?;
        Ok(canonical)
    }

    /// Returns the first rule violation for an instance, if any.
    pub fn validate(&self, value: &Value) -> Result<(), SchemaViolation> {
        match self.validate_report(value) {
            Ok(report) => match report.violations.into_iter().next() {
                Some(violation) => Err(violation),
                None => Ok(()),
            },
            Err(error) => Err(SchemaViolation {
                pointer: String::new(),
                rule: match error {
                    SchemaValidationError::InstanceTooLarge => "instanceTooLarge",
                    SchemaValidationError::StepBudgetExceeded => "stepBudgetExceeded",
                    SchemaValidationError::Cancelled => "cancelled",
                    SchemaValidationError::DeadlineExceeded => "deadlineExceeded",
                },
                detail: format!("validation stopped: {error:?}"),
            }),
        }
    }

    /// Validates an instance and retains at most the configured diagnostic count.
    pub fn validate_report(
        &self,
        value: &Value,
    ) -> Result<SchemaValidationReport, SchemaValidationError> {
        self.validate_report_with_control(value, &mut || Ok(()))
    }

    /// Validates an instance while periodically checking cancellation and deadlines.
    pub fn validate_report_with_control(
        &self,
        value: &Value,
        control: &mut dyn FnMut() -> Result<(), SchemaValidationError>,
    ) -> Result<SchemaValidationReport, SchemaValidationError> {
        if BoundedJsonSize::measure(value, self.limits.max_instance_bytes).is_err() {
            return Err(SchemaValidationError::InstanceTooLarge);
        }
        ProfileValidationRun::new(self, value, control).evaluate()
    }

    /// Validates an instance while allowing violations in observation mode.
    pub fn validate_with_mode(
        &self,
        value: &Value,
        mode: SchemaMode,
    ) -> Result<(), SchemaViolation> {
        match self.validate(value) {
            Err(_) if mode == SchemaMode::Observe => Ok(()),
            res => res,
        }
    }

    /// Applies defaults and validates according to an explicit observation mode.
    pub fn coerce_and_validate_with_mode(
        &self,
        value: &Value,
        mode: SchemaMode,
    ) -> Result<Value, SchemaViolation> {
        let mut canonical = value.clone();
        SchemaValidator::apply_defaults(&self.compiled, &mut canonical);

        match self.validate(&canonical) {
            Ok(()) => Ok(canonical),
            Err(_) if mode == SchemaMode::Observe => Ok(canonical),
            Err(violation) => Err(violation),
        }
    }
}

impl SchemaValidator {
    /// Checks schema syntax and profile support without creating a runtime validator.
    pub fn validate_schema_document(schema: &Map<String, Value>) -> Result<(), Vec<SchemaIssue>> {
        SchemaShape::validate_document(schema)
    }

    /// Collects instance diagnostics using the caller's base path.
    pub fn validate_instance(
        schema: &Map<String, Value>,
        instance: &Value,
        base_path: &str,
    ) -> Vec<SchemaIssue> {
        SchemaInstance::validate(schema, instance, base_path)
    }

    fn compile_schema(
        schema: &Value,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        if depth > limits.max_depth {
            out.error(
                SchemaPath::document_path(path),
                "schema_limit",
                format!("schema exceeds max_depth {}", limits.max_depth),
            );
            return;
        }
        let Some(schema) = schema.as_object() else {
            if !schema.is_boolean() {
                out.error(
                    SchemaPath::document_path(path),
                    "invalid_schema",
                    "schema must be an object or boolean",
                );
            }
            return;
        };

        SchemaShape::check_schema_keywords(schema, path, out);
        SchemaShape::check_declared_type(schema, path, out);
        SchemaShape::check_schema_properties(schema, path, depth, limits, patterns, out);
        SchemaShape::check_schema_required(schema, path, out);
        SchemaShape::check_schema_numeric_keywords(schema, path, out);
        SchemaShape::check_schema_enum(schema, path, limits, out);
        SchemaShape::check_schema_pattern(schema, path, limits, patterns, out);
        SchemaShape::check_schema_child_schemas(schema, path, depth, limits, patterns, out);
        SchemaShape::check_schema_combinators(schema, path, depth, limits, patterns, out);
        SchemaShape::check_schema_profile_keywords(schema, path, out);
        SchemaShape::check_pattern_properties(schema, path, depth, limits, patterns, out);
        SchemaShape::check_definition_schemas(schema, path, depth, limits, patterns, out);
        SchemaShape::check_prefix_items(schema, path, depth, limits, patterns, out);
        SchemaShape::check_condition_schemas(schema, path, depth, limits, patterns, out);
    }

    fn apply_defaults(schema: &Value, value: &mut Value) {
        let Some(schema) = schema.as_object() else {
            return;
        };
        if let Value::Object(object) = value {
            SchemaValidator::apply_object_defaults(schema, object);
        } else if let Value::Array(items) = value
            && let Some(item_schema) = schema.get("items")
        {
            for item in items {
                SchemaValidator::apply_defaults(item_schema, item);
            }
        }
    }

    fn apply_object_defaults(schema: &Map<String, Value>, object: &mut Map<String, Value>) {
        let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
            return;
        };
        for (name, child) in properties {
            if !object.contains_key(name)
                && let Some(default) = child.get("default")
            {
                object.insert(name.clone(), default.clone());
            }
            if let Some(current) = object.get_mut(name) {
                SchemaValidator::apply_defaults(child, current);
            }
        }
    }
}

impl SchemaShape {
    /// Keywords accepted by the bounded Flektor JSON Schema profile.
    pub const ALLOWED_KEYWORDS: [&'static str; 41] = [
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

    /// Returns the exact keywords accepted by Flektor Schema Profile v2.
    pub fn allowed_keywords() -> &'static [&'static str] {
        &Self::ALLOWED_KEYWORDS
    }

    /// Validates schema shape, constraints, and recursive child schemas.
    pub fn validate_document(schema: &Map<String, Value>) -> Result<(), Vec<SchemaIssue>> {
        SchemaValidator::compile(schema, SchemaLimits::default()).map(|_| ())
    }

    fn check_schema_keywords(
        schema: &Map<String, Value>,
        path: &str,
        out: &mut SchemaIssueCollector,
    ) {
        for keyword in schema.keys() {
            if !Self::ALLOWED_KEYWORDS.contains(&keyword.as_str()) {
                out.error(
                    SchemaPath::join(path, keyword),
                    "unsupported_schema_keyword",
                    format!("schema keyword \"{keyword}\" is not supported"),
                );
            }
        }
    }

    fn check_declared_type(
        schema: &Map<String, Value>,
        path: &str,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("type") else {
            return;
        };
        let valid = match raw {
            Value::String(name) => TYPES.contains(&name.as_str()),
            Value::Array(names) if !names.is_empty() => names
                .iter()
                .all(|name| name.as_str().is_some_and(|name| TYPES.contains(&name))),
            _ => false,
        };
        if !valid {
            out.error(
                SchemaPath::join(path, "type"),
                "invalid_schema",
                "type must name JSON types",
            );
        }
    }

    fn check_schema_properties(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("properties") else {
            return;
        };
        let Some(properties) = raw.as_object() else {
            out.error(
                SchemaPath::join(path, "properties"),
                "invalid_schema",
                "properties must be an object",
            );
            return;
        };
        if properties.len() > limits.max_properties {
            out.error(
                SchemaPath::join(path, "properties"),
                "schema_limit",
                format!("schema exceeds max_properties {}", limits.max_properties),
            );
        }
        for (name, child) in properties {
            SchemaValidator::compile_schema(
                child,
                &SchemaPath::join(&SchemaPath::join(path, "properties"), name),
                depth + 1,
                limits,
                patterns,
                out,
            );
        }
    }

    fn check_schema_required(
        schema: &Map<String, Value>,
        path: &str,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("required") else {
            return;
        };
        if !raw.is_array()
            || raw
                .as_array()
                .is_some_and(|items| items.iter().any(|item| !item.is_string()))
        {
            out.error(
                SchemaPath::join(path, "required"),
                "invalid_schema",
                "required must be an array of strings",
            );
        }
    }

    fn check_schema_numeric_keywords(
        schema: &Map<String, Value>,
        path: &str,
        out: &mut SchemaIssueCollector,
    ) {
        for key in [
            "minItems",
            "maxItems",
            "minLength",
            "maxLength",
            "minProperties",
            "maxProperties",
            "minContains",
            "maxContains",
        ] {
            if let Some(raw) = schema.get(key)
                && raw.as_u64().is_none()
            {
                out.error(
                    SchemaPath::join(path, key),
                    "invalid_schema",
                    format!("{key} must be a non-negative integer"),
                );
            }
        }
        for key in [
            "minimum",
            "maximum",
            "exclusiveMinimum",
            "exclusiveMaximum",
            "multipleOf",
        ] {
            if let Some(raw) = schema.get(key)
                && !raw.is_number()
            {
                out.error(
                    SchemaPath::join(path, key),
                    "invalid_schema",
                    format!("{key} must be a number"),
                );
            }
        }
        if schema
            .get("multipleOf")
            .and_then(Value::as_f64)
            .is_some_and(|value| value <= 0.0)
        {
            out.error(
                SchemaPath::join(path, "multipleOf"),
                "invalid_schema",
                "multipleOf must be greater than zero",
            );
        }
    }

    fn check_schema_enum(
        schema: &Map<String, Value>,
        path: &str,
        limits: SchemaLimits,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("enum") else {
            return;
        };
        match raw {
            Value::Array(values) if !values.is_empty() => {
                if values.len() > limits.max_enum_values {
                    out.error(
                        SchemaPath::join(path, "enum"),
                        "schema_limit",
                        format!("schema exceeds max_enum_values {}", limits.max_enum_values),
                    );
                }
            }
            _ => out.error(
                SchemaPath::join(path, "enum"),
                "invalid_schema",
                "enum must be a non-empty array",
            ),
        }
    }

    fn check_schema_pattern(
        schema: &Map<String, Value>,
        path: &str,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("pattern") else {
            return;
        };
        match raw.as_str() {
            Some(pattern) if pattern.len() <= limits.max_pattern_len => match Regex::new(pattern) {
                Ok(regex) => patterns.push((pattern.to_string(), regex)),
                Err(_) => out.error(
                    SchemaPath::join(path, "pattern"),
                    "invalid_schema",
                    "pattern is not a valid regular expression",
                ),
            },
            Some(_) => out.error(
                SchemaPath::join(path, "pattern"),
                "schema_limit",
                format!("pattern exceeds max_pattern_len {}", limits.max_pattern_len),
            ),
            None => out.error(
                SchemaPath::join(path, "pattern"),
                "invalid_schema",
                "pattern must be a string",
            ),
        }
    }

    fn check_schema_child_schemas(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        for key in ["additionalProperties", "items"] {
            let Some(raw) = schema.get(key) else {
                continue;
            };
            match raw {
                Value::Object(_) | Value::Bool(_) => {
                    SchemaValidator::compile_schema(
                        raw,
                        &SchemaPath::join(path, key),
                        depth + 1,
                        limits,
                        patterns,
                        out,
                    );
                }
                _ => out.error(
                    SchemaPath::join(path, key),
                    "invalid_schema",
                    format!("{key} must be a schema"),
                ),
            }
        }
    }

    fn check_schema_combinators(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        for key in ["oneOf", "anyOf", "allOf"] {
            let Some(raw) = schema.get(key) else {
                continue;
            };
            match raw {
                Value::Array(branches) if !branches.is_empty() => {
                    for (index, branch) in branches.iter().enumerate() {
                        SchemaValidator::compile_schema(
                            branch,
                            &format!("{}[{index}]", SchemaPath::join(path, key)),
                            depth + 1,
                            limits,
                            patterns,
                            out,
                        );
                    }
                }
                _ => out.error(
                    SchemaPath::join(path, key),
                    "invalid_schema",
                    format!("{key} must be a non-empty array"),
                ),
            }
        }
    }

    fn check_schema_profile_keywords(
        schema: &Map<String, Value>,
        path: &str,
        out: &mut SchemaIssueCollector,
    ) {
        if let Some(reference) = schema.get("$ref") {
            match reference.as_str() {
                Some(reference) if SchemaPath::decode_reference(reference).is_some() => {}
                _ => out.error(
                    SchemaPath::join(path, "$ref"),
                    "unsupported_schema_ref",
                    "$ref must target a local #/$defs JSON Pointer",
                ),
            }
        }
        if let Some(format) = schema.get("format") {
            match format.as_str() {
                Some(format) if SchemaFormat::supports(format) => {}
                Some(format) => out.error(
                    SchemaPath::join(path, "format"),
                    "unsupported_schema_format",
                    format!("format \"{format}\" is not supported"),
                ),
                None => out.error(
                    SchemaPath::join(path, "format"),
                    "invalid_schema",
                    "format must be a string",
                ),
            }
        }
        if let Some(content_encoding) = schema.get("contentEncoding")
            && !content_encoding.is_string()
        {
            out.error(
                SchemaPath::join(path, "contentEncoding"),
                "invalid_schema",
                "contentEncoding must be a string",
            );
        }
        if let Some(unique) = schema.get("uniqueItems")
            && !unique.is_boolean()
        {
            out.error(
                SchemaPath::join(path, "uniqueItems"),
                "invalid_schema",
                "uniqueItems must be a boolean",
            );
        }
        if let Some(classification) = schema.get("x-flektor-classification")
            && !classification
                .as_str()
                .is_some_and(valid_classification_label)
        {
            out.error(
                SchemaPath::join(path, "x-flektor-classification"),
                "invalid_schema",
                "x-flektor-classification must be a lowercase classification label",
            );
        }
        if let Some(dependencies) = schema.get("dependentRequired") {
            let Some(dependencies) = dependencies.as_object() else {
                out.error(
                    SchemaPath::join(path, "dependentRequired"),
                    "invalid_schema",
                    "dependentRequired must be an object of property-name arrays",
                );
                return;
            };
            for (name, required) in dependencies {
                if !required
                    .as_array()
                    .is_some_and(|items| items.iter().all(Value::is_string))
                {
                    out.error(
                        SchemaPath::join(&SchemaPath::join(path, "dependentRequired"), name),
                        "invalid_schema",
                        "dependentRequired values must be arrays of strings",
                    );
                }
            }
        }
        for (minimum_key, maximum_key) in [
            ("minProperties", "maxProperties"),
            ("minContains", "maxContains"),
        ] {
            if let (Some(minimum), Some(maximum)) = (
                schema.get(minimum_key).and_then(Value::as_u64),
                schema.get(maximum_key).and_then(Value::as_u64),
            ) && minimum > maximum
            {
                out.error(
                    SchemaPath::join(path, maximum_key),
                    "invalid_schema",
                    format!("{maximum_key} must not be less than {minimum}"),
                );
            }
        }
    }

    fn check_pattern_properties(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("patternProperties") else {
            return;
        };
        let Some(properties) = raw.as_object() else {
            out.error(
                SchemaPath::join(path, "patternProperties"),
                "invalid_schema",
                "patternProperties must be an object",
            );
            return;
        };
        for (pattern, child) in properties {
            let pattern_path =
                SchemaPath::join(&SchemaPath::join(path, "patternProperties"), pattern);
            if pattern.len() > limits.max_pattern_len {
                out.error(
                    &pattern_path,
                    "schema_limit",
                    "pattern exceeds max_pattern_len",
                );
            } else if let Ok(regex) = Regex::new(pattern) {
                patterns.push((pattern.clone(), regex));
            } else {
                out.error(
                    &pattern_path,
                    "invalid_schema",
                    "pattern is not a valid regular expression",
                );
            }
            SchemaValidator::compile_schema(child, &pattern_path, depth + 1, limits, patterns, out);
        }
    }

    fn check_definition_schemas(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("$defs") else {
            return;
        };
        let Some(definitions) = raw.as_object() else {
            out.error(
                SchemaPath::join(path, "$defs"),
                "invalid_schema",
                "$defs must be an object",
            );
            return;
        };
        for (name, child) in definitions {
            SchemaValidator::compile_schema(
                child,
                &SchemaPath::join(&SchemaPath::join(path, "$defs"), name),
                depth + 1,
                limits,
                patterns,
                out,
            );
        }
    }

    fn check_prefix_items(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        let Some(raw) = schema.get("prefixItems") else {
            return;
        };
        let Some(items) = raw.as_array() else {
            out.error(
                SchemaPath::join(path, "prefixItems"),
                "invalid_schema",
                "prefixItems must be an array of schemas",
            );
            return;
        };
        for (index, child) in items.iter().enumerate() {
            SchemaValidator::compile_schema(
                child,
                &format!("{}[{index}]", SchemaPath::join(path, "prefixItems")),
                depth + 1,
                limits,
                patterns,
                out,
            );
        }
    }

    fn check_condition_schemas(
        schema: &Map<String, Value>,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        patterns: &mut Vec<(String, Regex)>,
        out: &mut SchemaIssueCollector,
    ) {
        for key in ["not", "if", "then", "else", "contains", "propertyNames"] {
            let Some(child) = schema.get(key) else {
                continue;
            };
            SchemaValidator::compile_schema(
                child,
                &SchemaPath::join(path, key),
                depth + 1,
                limits,
                patterns,
                out,
            );
        }
    }

    fn check_reference_graph(root: &Value, limits: SchemaLimits, out: &mut SchemaIssueCollector) {
        Self::check_reference_node(root, root, "", 0, limits, &mut Vec::new(), out);
    }

    fn check_reference_node(
        node: &Value,
        root: &Value,
        path: &str,
        depth: usize,
        limits: SchemaLimits,
        active: &mut Vec<String>,
        out: &mut SchemaIssueCollector,
    ) {
        if depth > limits.max_depth {
            return;
        }
        let Some(schema) = node.as_object() else {
            return;
        };
        if let Some(reference) = schema.get("$ref").and_then(Value::as_str)
            && let Some(tokens) = SchemaPath::decode_reference(reference)
            && !active.iter().any(|current| current == reference)
        {
            if active.len() >= limits.max_ref_depth {
                out.error(
                    SchemaPath::join(path, "$ref"),
                    "schema_limit",
                    format!("schema exceeds max_ref_depth {}", limits.max_ref_depth),
                );
            } else if let Some(target) = Self::resolve_schema_pointer(root, &tokens) {
                active.push(reference.to_string());
                Self::check_reference_node(
                    target,
                    root,
                    &SchemaPath::join(path, "$ref"),
                    depth + 1,
                    limits,
                    active,
                    out,
                );
                active.pop();
            } else {
                out.error(
                    SchemaPath::join(path, "$ref"),
                    "invalid_schema_ref",
                    "local schema reference target does not exist",
                );
            }
        }
        for key in ["$defs", "properties", "patternProperties"] {
            if let Some(children) = schema.get(key).and_then(Value::as_object) {
                for (name, child) in children {
                    Self::check_reference_node(
                        child,
                        root,
                        &SchemaPath::join(&SchemaPath::join(path, key), name),
                        depth + 1,
                        limits,
                        active,
                        out,
                    );
                }
            }
        }
        for key in [
            "items",
            "additionalProperties",
            "contains",
            "not",
            "if",
            "then",
            "else",
            "propertyNames",
        ] {
            if let Some(child) = schema.get(key) {
                Self::check_reference_node(
                    child,
                    root,
                    &SchemaPath::join(path, key),
                    depth + 1,
                    limits,
                    active,
                    out,
                );
            }
        }
        for key in ["prefixItems", "oneOf", "anyOf", "allOf"] {
            if let Some(children) = schema.get(key).and_then(Value::as_array) {
                for (index, child) in children.iter().enumerate() {
                    Self::check_reference_node(
                        child,
                        root,
                        &format!("{}[{index}]", SchemaPath::join(path, key)),
                        depth + 1,
                        limits,
                        active,
                        out,
                    );
                }
            }
        }
    }

    fn resolve_schema_pointer<'a>(root: &'a Value, tokens: &[String]) -> Option<&'a Value> {
        tokens
            .iter()
            .try_fold(root, |current, token| current.as_object()?.get(token))
    }
}

fn valid_classification_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.as_bytes()[0].is_ascii_lowercase()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
}

impl SchemaInstance {
    /// Validates an instance against the supported schema profile and applies the caller's base path.
    pub fn validate(
        schema: &Map<String, Value>,
        instance: &Value,
        base_path: &str,
    ) -> Vec<SchemaIssue> {
        let validator = match SchemaValidator::compile(schema, SchemaLimits::default()) {
            Ok(validator) => validator,
            Err(issues) => return issues,
        };
        match validator.validate_report(instance) {
            Ok(report) => {
                let truncated = report.truncated;
                let mut issues = report
                    .violations
                    .into_iter()
                    .map(|violation| {
                        SchemaIssue::new(
                            Self::instance_path(base_path, &violation.pointer, instance),
                            violation.rule,
                            violation.detail,
                        )
                    })
                    .collect::<Vec<_>>();
                if truncated && let Some(last) = issues.last_mut() {
                    *last = SchemaIssue::new(
                        SchemaPath::display_path(base_path),
                        "diagnostic_limit",
                        "validation diagnostics exceeded max_errors",
                    );
                }
                issues
            }
            Err(error) => vec![SchemaIssue::new(
                SchemaPath::display_path(base_path),
                Self::validation_error_code(error),
                format!("validation stopped: {error:?}"),
            )],
        }
    }

    fn validation_error_code(error: SchemaValidationError) -> &'static str {
        match error {
            SchemaValidationError::InstanceTooLarge => "instance_limit",
            SchemaValidationError::StepBudgetExceeded => "validation_limit",
            SchemaValidationError::Cancelled => "cancelled",
            SchemaValidationError::DeadlineExceeded => "deadline_exceeded",
        }
    }

    fn instance_path(base_path: &str, pointer: &str, instance: &Value) -> String {
        let mut path = base_path.to_owned();
        let mut current = Some(instance);
        for token in pointer.split('/').skip(1) {
            let token = Self::decode_pointer_token(token);
            if let Some(items) = current.and_then(Value::as_array)
                && let Ok(index) = token.parse::<usize>()
                && let Some(item) = items.get(index)
            {
                path.push_str(&format!("[{index}]"));
                current = Some(item);
            } else {
                if !path.is_empty() {
                    path.push('.');
                }
                path.push_str(&token);
                current = current.and_then(|value| value.as_object()?.get(&token));
            }
        }
        SchemaPath::display_path(&path)
    }

    fn decode_pointer_token(token: &str) -> String {
        let mut decoded = String::with_capacity(token.len());
        let mut chars = token.chars();
        while let Some(character) = chars.next() {
            if character != '~' {
                decoded.push(character);
                continue;
            }
            match chars.next() {
                Some('0') => decoded.push('~'),
                Some('1') => decoded.push('/'),
                Some(other) => {
                    decoded.push('~');
                    decoded.push(other);
                }
                None => decoded.push('~'),
            }
        }
        decoded
    }
}
