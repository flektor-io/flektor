use regex_lite::Regex;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::mem::take;
use std::net::Ipv6Addr;

use serde_json::{Map, Number, Value};

use super::model::{
    MAX_SCHEMA_DEPTH, SchemaLimits, SchemaValidationError, SchemaValidationReport, SchemaValidator,
    SchemaViolation,
};
use super::shape::{JsonType, SchemaPath};

pub(super) struct ProfileValidationRun<'a> {
    root: &'a Value,
    value: &'a Value,
    patterns: &'a [(String, Regex)],
    pattern_index: &'a HashMap<String, usize>,
    path: String,
    limits: SchemaLimits,
    report: SchemaValidationReport,
    steps: usize,
    control: &'a mut dyn FnMut() -> Result<(), SchemaValidationError>,
    reference_stack: Vec<String>,
    probes: Vec<bool>,
}

impl<'a> ProfileValidationRun<'a> {
    pub(super) fn new(
        validator: &'a SchemaValidator,
        value: &'a Value,
        control: &'a mut dyn FnMut() -> Result<(), SchemaValidationError>,
    ) -> Self {
        Self {
            root: &validator.compiled,
            value,
            patterns: &validator.patterns,
            pattern_index: &validator.pattern_index,
            path: String::new(),
            limits: validator.limits,
            report: SchemaValidationReport::default(),
            steps: 0,
            control,
            reference_stack: Vec::new(),
            probes: Vec::new(),
        }
    }

    pub(super) fn evaluate(mut self) -> Result<SchemaValidationReport, SchemaValidationError> {
        (self.control)()?;
        let root = self.root;
        let value = self.value;
        self.evaluate_schema(root, value, 0)?;
        (self.control)()?;
        Ok(self.report)
    }

    fn evaluate_schema(
        &mut self,
        schema: &Value,
        value: &Value,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        self.tick()?;
        if depth > MAX_SCHEMA_DEPTH {
            self.push("maxDepth", "value exceeds the schema depth limit");
            return Ok(());
        }
        if schema == &Value::Bool(false) {
            self.push("const", "schema rejects this value");
            return Ok(());
        }
        let Some(schema) = schema.as_object() else {
            return Ok(());
        };

        self.evaluate_reference(schema, value, depth)?;
        self.evaluate_type(schema, value);
        self.evaluate_const(schema, value);
        self.evaluate_enum(schema, value);
        self.evaluate_numbers(schema, value);
        self.evaluate_strings(schema, value);
        self.evaluate_arrays(schema, value, depth)?;
        self.evaluate_objects(schema, value, depth)?;
        self.evaluate_combinators(schema, value, depth)?;
        Ok(())
    }

    fn evaluate_reference(
        &mut self,
        schema: &Map<String, Value>,
        value: &Value,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        let Some(reference) = schema.get("$ref").and_then(Value::as_str) else {
            return Ok(());
        };
        let Some(tokens) = SchemaPath::decode_reference(reference) else {
            self.push(
                "$ref",
                "reference is outside the supported local $defs path",
            );
            return Ok(());
        };
        let target = Self::resolve_pointer(self.root, &tokens);
        let Some(target) = target else {
            self.push("$ref", "reference target is unavailable");
            return Ok(());
        };
        if self.reference_stack.len() >= self.limits.max_ref_depth {
            self.push("$ref", "reference recursion exceeds the configured limit");
            return Ok(());
        }
        self.reference_stack.push(reference.to_owned());
        let result = self.evaluate_schema(target, value, depth + 1);
        self.reference_stack.pop();
        result
    }

    fn resolve_pointer<'b>(root: &'b Value, tokens: &[String]) -> Option<&'b Value> {
        tokens.iter().try_fold(root, |current, token| {
            if let Some(object) = current.as_object() {
                object.get(token)
            } else if let Some(items) = current.as_array() {
                token
                    .parse::<usize>()
                    .ok()
                    .and_then(|index| items.get(index))
            } else {
                None
            }
        })
    }

    fn evaluate_type(&mut self, schema: &Map<String, Value>, value: &Value) {
        if let Some(types) = schema.get("type")
            && !JsonType::type_matches(types, value)
        {
            self.push(
                "type",
                &format!(
                    "expected {}, got {}",
                    JsonType::type_description(types),
                    JsonType::type_name(value)
                ),
            );
        }
    }

    fn evaluate_const(&mut self, schema: &Map<String, Value>, value: &Value) {
        if schema
            .get("const")
            .is_some_and(|expected| !JsonValueEquality::matches(expected, value))
        {
            self.push("const", "value does not equal the declared const");
        }
    }

    fn evaluate_enum(&mut self, schema: &Map<String, Value>, value: &Value) {
        if let Some(Value::Array(allowed)) = schema.get("enum")
            && !allowed
                .iter()
                .any(|candidate| JsonValueEquality::matches(candidate, value))
        {
            self.push("enum", "value is not one of the declared enum values");
        }
    }

    fn evaluate_numbers(&mut self, schema: &Map<String, Value>, value: &Value) {
        let Some(number) = value.as_f64() else {
            return;
        };
        for (keyword, inclusive, lower) in [
            ("minimum", true, true),
            ("maximum", true, false),
            ("exclusiveMinimum", false, true),
            ("exclusiveMaximum", false, false),
        ] {
            let Some(bound) = schema.get(keyword).and_then(Value::as_f64) else {
                continue;
            };
            let invalid = match (lower, inclusive) {
                (true, true) => number < bound,
                (true, false) => number <= bound,
                (false, true) => number > bound,
                (false, false) => number >= bound,
            };
            if invalid {
                self.push(keyword, &format!("number violates {keyword}"));
            }
        }
        if let Some(divisor) = schema.get("multipleOf").and_then(Value::as_number)
            && !DecimalMultiple::is_multiple(value.as_number(), divisor)
        {
            self.push(
                "multipleOf",
                "number is not a multiple of the declared divisor",
            );
        }
    }

    fn evaluate_strings(&mut self, schema: &Map<String, Value>, value: &Value) {
        let Some(text) = value.as_str() else {
            return;
        };
        let length = text.chars().count() as u64;
        if schema
            .get("minLength")
            .and_then(Value::as_u64)
            .is_some_and(|minimum| length < minimum)
        {
            self.push("minLength", "string is shorter than the declared minimum");
        }
        if schema
            .get("maxLength")
            .and_then(Value::as_u64)
            .is_some_and(|maximum| length > maximum)
        {
            self.push("maxLength", "string is longer than the declared maximum");
        }
        if let Some(pattern) = schema.get("pattern").and_then(Value::as_str)
            && self
                .pattern(pattern)
                .is_some_and(|regex| !regex.is_match(text))
        {
            self.push("pattern", "string does not match the declared pattern");
        }
        if let Some(format) = schema.get("format").and_then(Value::as_str)
            && !SchemaFormat::is_valid(format, text)
        {
            self.push("format", &format!("string is not a valid {format}"));
        }
    }

    fn evaluate_arrays(
        &mut self,
        schema: &Map<String, Value>,
        value: &Value,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        let Some(items) = value.as_array() else {
            return Ok(());
        };
        if schema
            .get("minItems")
            .and_then(Value::as_u64)
            .is_some_and(|minimum| (items.len() as u64) < minimum)
        {
            self.push("minItems", "array has fewer items than declared");
        }
        if schema
            .get("maxItems")
            .and_then(Value::as_u64)
            .is_some_and(|maximum| items.len() as u64 > maximum)
        {
            self.push("maxItems", "array has more items than declared");
        }
        if schema.get("uniqueItems") == Some(&Value::Bool(true)) {
            let hasher = RandomState::new();
            let mut buckets: HashMap<u64, Vec<usize>> = HashMap::with_capacity(items.len());
            for (index, item) in items.iter().enumerate() {
                self.tick()?;
                let hash = hasher.hash_one(SchemaValueHash::new(item, &hasher));
                let bucket = buckets.entry(hash).or_default();
                let mut duplicate = false;
                for &earlier in bucket.iter() {
                    self.tick()?;
                    if JsonValueEquality::matches(&items[earlier], item) {
                        duplicate = true;
                        break;
                    }
                }
                if duplicate {
                    self.push("uniqueItems", "array items must be unique");
                    break;
                }
                bucket.push(index);
            }
        }

        let prefix = schema.get("prefixItems").and_then(Value::as_array);
        if let Some(prefix) = prefix {
            for (index, child) in prefix.iter().enumerate().take(items.len()) {
                self.evaluate_child_index(child, &items[index], index, depth + 1)?;
            }
        }
        if let Some(item_schema) = schema.get("items") {
            let start = prefix.map_or(0, |prefix| prefix.len());
            for (index, item) in items.iter().enumerate().skip(start) {
                self.evaluate_child_index(item_schema, item, index, depth + 1)?;
            }
        }
        if let Some(contains) = schema.get("contains") {
            let mut matches = 0usize;
            for item in items {
                if self.matches(contains, item, depth + 1)? {
                    matches = matches.saturating_add(1);
                }
            }
            let minimum = schema
                .get("minContains")
                .and_then(Value::as_u64)
                .map_or(1, |value| value as usize);
            let maximum = schema
                .get("maxContains")
                .and_then(Value::as_u64)
                .map(|value| value as usize);
            if matches < minimum || maximum.is_some_and(|limit| matches > limit) {
                self.push(
                    "contains",
                    "array contains an invalid number of matching items",
                );
            }
        }
        Ok(())
    }

    fn evaluate_objects(
        &mut self,
        schema: &Map<String, Value>,
        value: &Value,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        let Some(object) = value.as_object() else {
            return Ok(());
        };
        let properties = schema.get("properties").and_then(Value::as_object);
        let patterns = schema.get("patternProperties").and_then(Value::as_object);
        if schema
            .get("minProperties")
            .and_then(Value::as_u64)
            .is_some_and(|minimum| (object.len() as u64) < minimum)
        {
            self.push("minProperties", "object has fewer properties than declared");
        }
        if schema
            .get("maxProperties")
            .and_then(Value::as_u64)
            .is_some_and(|maximum| object.len() as u64 > maximum)
        {
            self.push("maxProperties", "object has more properties than declared");
        }
        if let Some(Value::Array(required)) = schema.get("required") {
            for name in required.iter().filter_map(Value::as_str) {
                self.tick()?;
                if !object.contains_key(name) {
                    self.push_child(name, "required", "required property is missing");
                }
            }
        }
        if let Some(Value::Object(dependencies)) = schema.get("dependentRequired") {
            for (trigger, required) in dependencies {
                if !object.contains_key(trigger) {
                    continue;
                }
                if let Some(required) = required.as_array() {
                    for name in required.iter().filter_map(Value::as_str) {
                        self.tick()?;
                        if !object.contains_key(name) {
                            self.push_child(
                                name,
                                "dependentRequired",
                                "dependent property is required",
                            );
                        }
                    }
                }
            }
        }
        if let Some(properties) = properties {
            for (name, child) in properties {
                let Some(current) = object.get(name) else {
                    continue;
                };
                self.tick()?;
                self.evaluate_child(child, current, name, depth + 1)?;
            }
        }
        for (name, current) in object {
            self.tick()?;
            let mut matched = properties.is_some_and(|known| known.contains_key(name));
            if let Some(name_schema) = schema.get("propertyNames") {
                self.evaluate_child(name_schema, &Value::String(name.clone()), name, depth + 1)?;
            }
            if let Some(patterns) = patterns {
                for (pattern, child) in patterns {
                    if self
                        .pattern(pattern)
                        .is_some_and(|regex| regex.is_match(name))
                    {
                        matched = true;
                        self.evaluate_child(child, current, name, depth + 1)?;
                    }
                }
            }
            if !matched && let Some(additional) = schema.get("additionalProperties") {
                if additional == &Value::Bool(false) {
                    self.push_child(
                        name,
                        "additionalProperties",
                        "additional property is not allowed",
                    );
                } else {
                    self.evaluate_child(additional, current, name, depth + 1)?;
                }
            }
        }
        Ok(())
    }

    fn evaluate_combinators(
        &mut self,
        schema: &Map<String, Value>,
        value: &Value,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        for keyword in ["anyOf", "oneOf", "allOf"] {
            let Some(Value::Array(branches)) = schema.get(keyword) else {
                continue;
            };
            let mut matches = 0usize;
            for branch in branches {
                if self.matches(branch, value, depth + 1)? {
                    matches = matches.saturating_add(1);
                }
            }
            let valid = match keyword {
                "anyOf" => matches > 0,
                "oneOf" => matches == 1,
                _ => matches == branches.len(),
            };
            if !valid {
                self.push(keyword, &format!("value does not satisfy {keyword}"));
            }
        }
        if let Some(not) = schema.get("not")
            && self.matches(not, value, depth + 1)?
        {
            self.push("not", "value matches the schema forbidden by not");
        }
        if let Some(condition) = schema.get("if") {
            let branch = if self.matches(condition, value, depth + 1)? {
                schema.get("then")
            } else {
                schema.get("else")
            };
            if let Some(branch) = branch {
                self.evaluate_schema(branch, value, depth + 1)?;
            }
        }
        Ok(())
    }

    fn matches(
        &mut self,
        schema: &Value,
        value: &Value,
        depth: usize,
    ) -> Result<bool, SchemaValidationError> {
        let parent_path = take(&mut self.path);
        self.probes.push(false);
        let result = self.evaluate_schema(schema, value, depth);
        self.path = parent_path;
        result?;
        Ok(!self.probes.pop().unwrap_or(true))
    }

    fn pattern(&self, pattern: &str) -> Option<&Regex> {
        self.pattern_index
            .get(pattern)
            .map(|index| &self.patterns[*index].1)
    }

    fn tick(&mut self) -> Result<(), SchemaValidationError> {
        if self.steps >= self.limits.max_validation_steps {
            return Err(SchemaValidationError::StepBudgetExceeded);
        }
        self.steps += 1;
        if self.steps.is_multiple_of(64) {
            (self.control)()?;
        }
        Ok(())
    }

    fn evaluate_child(
        &mut self,
        schema: &Value,
        value: &Value,
        segment: &str,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        let mark = self.path.len();
        SchemaPath::push_pointer(&mut self.path, segment);
        let result = self.evaluate_schema(schema, value, depth);
        self.path.truncate(mark);
        result
    }

    fn evaluate_child_index(
        &mut self,
        schema: &Value,
        value: &Value,
        index: usize,
        depth: usize,
    ) -> Result<(), SchemaValidationError> {
        let mark = self.path.len();
        SchemaPath::push_pointer_index(&mut self.path, index);
        let result = self.evaluate_schema(schema, value, depth);
        self.path.truncate(mark);
        result
    }

    fn push_child(&mut self, segment: &str, rule: &'static str, detail: &str) {
        let mark = self.path.len();
        SchemaPath::push_pointer(&mut self.path, segment);
        self.push(rule, detail);
        self.path.truncate(mark);
    }

    fn push(&mut self, rule: &'static str, detail: &str) {
        if let Some(probe) = self.probes.last_mut() {
            *probe = true;
            return;
        }
        if self.report.violations.len() >= self.limits.max_errors {
            self.report.truncated = true;
            return;
        }
        self.report.violations.push(SchemaViolation {
            pointer: self.path.clone(),
            rule,
            detail: detail.to_string(),
        });
    }
}

struct DecimalMultiple;

struct JsonValueEquality;

struct SchemaValueHash<'a> {
    value: &'a Value,
    random_state: &'a RandomState,
}

impl<'a> SchemaValueHash<'a> {
    fn new(value: &'a Value, random_state: &'a RandomState) -> Self {
        Self {
            value,
            random_state,
        }
    }
}

impl Hash for SchemaValueHash<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self.value {
            Value::Null => 0_u8.hash(state),
            Value::Bool(value) => {
                1_u8.hash(state);
                value.hash(state);
            }
            Value::Number(number) => {
                2_u8.hash(state);
                if let Some(value) = number.as_f64() {
                    0_u8.hash(state);
                    let normalized = if value == 0.0 { 0.0 } else { value };
                    normalized.to_bits().hash(state);
                } else {
                    1_u8.hash(state);
                    number.to_string().hash(state);
                }
            }
            Value::String(value) => {
                3_u8.hash(state);
                value.len().hash(state);
                state.write(value.as_bytes());
            }
            Value::Array(values) => {
                4_u8.hash(state);
                values.len().hash(state);
                for value in values {
                    Self::new(value, self.random_state).hash(state);
                }
            }
            Value::Object(values) => {
                5_u8.hash(state);
                values.len().hash(state);
                let entries = values.iter().fold(0_u64, |combined, (key, value)| {
                    combined.wrapping_add(
                        self.random_state
                            .hash_one((key.as_str(), Self::new(value, self.random_state))),
                    )
                });
                entries.hash(state);
            }
        }
    }
}

impl JsonValueEquality {
    fn matches(left: &Value, right: &Value) -> bool {
        match (left, right) {
            (Value::Number(left), Value::Number(right)) => Self::numbers_match(left, right),
            (Value::Array(left), Value::Array(right)) => {
                left.len() == right.len()
                    && left
                        .iter()
                        .zip(right)
                        .all(|(left, right)| Self::matches(left, right))
            }
            (Value::Object(left), Value::Object(right)) => {
                left.len() == right.len()
                    && left.iter().all(|(key, left)| {
                        right
                            .get(key)
                            .is_some_and(|right| Self::matches(left, right))
                    })
            }
            _ => left == right,
        }
    }

    fn numbers_match(left: &Number, right: &Number) -> bool {
        if left == right {
            return true;
        }
        let (Some(left_value), Some(right_value)) = (left.as_f64(), right.as_f64()) else {
            return false;
        };
        left_value == right_value
            && Self::integer_round_trip_is_exact(left, left_value)
            && Self::integer_round_trip_is_exact(right, right_value)
    }

    fn integer_round_trip_is_exact(value: &Number, approximate: f64) -> bool {
        if let Some(value) = value.as_i64() {
            approximate >= i64::MIN as f64
                && approximate < -(i64::MIN as f64)
                && approximate as i64 == value
        } else if let Some(value) = value.as_u64() {
            approximate >= 0.0
                && approximate < (u64::MAX as f64 + 1.0)
                && approximate as u64 == value
        } else {
            true
        }
    }
}

impl DecimalMultiple {
    fn is_multiple(value: Option<&Number>, divisor: &Number) -> bool {
        let Some(value) = value else {
            return true;
        };
        let value = value.to_string();
        let divisor = divisor.to_string();
        match (Self::parse(&value), Self::parse(&divisor)) {
            (Some((left, left_scale)), Some((right, right_scale))) if right != 0 => {
                let scale = left_scale.max(right_scale);
                let left = Self::scale(left, scale - left_scale);
                let right = Self::scale(right, scale - right_scale);
                match (left, right) {
                    (Some(left), Some(right)) if right != 0 => left % right == 0,
                    _ => Self::float_multiple(&value, &divisor),
                }
            }
            _ => Self::float_multiple(&value, &divisor),
        }
    }

    fn parse(value: &str) -> Option<(i128, i32)> {
        let (mantissa, exponent) = match value.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, exponent.parse::<i32>().ok()?),
            None => (value, 0),
        };
        let negative = mantissa.starts_with('-');
        let unsigned = mantissa.trim_start_matches(['-', '+']);
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let digits = format!("{whole}{fraction}");
        let mut coefficient = digits.parse::<i128>().ok()?;
        if negative {
            coefficient = coefficient.checked_neg()?;
        }
        let scale = i32::try_from(fraction.len()).ok()?.checked_sub(exponent)?;
        if scale < 0 {
            coefficient = Self::scale(coefficient, -scale)?;
            Some((coefficient, 0))
        } else {
            Some((coefficient, scale))
        }
    }

    fn scale(value: i128, places: i32) -> Option<i128> {
        let factor = 10i128.checked_pow(u32::try_from(places).ok()?)?;
        value.checked_mul(factor)
    }

    fn float_multiple(value: &str, divisor: &str) -> bool {
        let Ok(value) = value.parse::<f64>() else {
            return false;
        };
        let Ok(divisor) = divisor.parse::<f64>() else {
            return false;
        };
        let ratio = value / divisor;
        ratio.is_finite()
            && (ratio - ratio.round()).abs() <= f64::EPSILON * ratio.abs().max(1.0) * 4.0
    }
}

pub(super) struct SchemaFormat;

impl SchemaFormat {
    pub(super) fn supports(format: &str) -> bool {
        matches!(
            format,
            "date-time" | "uri" | "date" | "uuid" | "email" | "ipv4" | "ipv6"
        )
    }

    fn is_valid(format: &str, value: &str) -> bool {
        match format {
            "date-time" => Self::is_date_time(value),
            "uri" => Self::is_uri(value),
            "date" => Self::date(value).is_some_and(|(year, _, _)| year >= 1),
            "uuid" => Self::is_uuid(value),
            "email" => Self::is_email(value),
            "ipv4" => Self::is_ipv4(value),
            "ipv6" => Self::is_ipv6(value),
            _ => true,
        }
    }

    fn is_uuid(value: &str) -> bool {
        let bytes = value.as_bytes();
        bytes.len() == 36
            && bytes.iter().enumerate().all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => *byte == b'-',
                _ => byte.is_ascii_hexdigit(),
            })
    }

    fn is_email(value: &str) -> bool {
        let bytes = value.as_bytes();
        if bytes.len() > 254 {
            return false;
        }

        let mut in_domain = false;
        let mut local_length = 0;
        let mut local_ends_with_dot = false;
        let mut domain_label_length = 0;
        let mut domain_ends_with_hyphen = false;

        for byte in bytes.iter().copied() {
            if !byte.is_ascii() {
                return false;
            }
            if !in_domain {
                if byte == b'@' {
                    if local_length == 0 || local_length > 64 || local_ends_with_dot {
                        return false;
                    }
                    in_domain = true;
                    continue;
                }
                if byte == b'.' {
                    if local_length == 0 || local_ends_with_dot {
                        return false;
                    }
                    local_ends_with_dot = true;
                } else {
                    let atom = byte.is_ascii_alphanumeric()
                        || matches!(
                            byte,
                            b'!' | b'#'
                                | b'$'
                                | b'%'
                                | b'&'
                                | b'\''
                                | b'*'
                                | b'+'
                                | b'-'
                                | b'/'
                                | b'='
                                | b'?'
                                | b'^'
                                | b'_'
                                | b'`'
                                | b'{'
                                | b'|'
                                | b'}'
                                | b'~'
                        );
                    if !atom {
                        return false;
                    }
                    local_ends_with_dot = false;
                }
                local_length += 1;
                if local_length > 64 {
                    return false;
                }
                continue;
            }

            if byte == b'.' {
                if domain_label_length == 0 || domain_ends_with_hyphen {
                    return false;
                }
                domain_label_length = 0;
                domain_ends_with_hyphen = false;
                continue;
            }
            if byte == b'-' {
                if domain_label_length == 0 {
                    return false;
                }
                domain_ends_with_hyphen = true;
            } else if byte.is_ascii_alphanumeric() {
                domain_ends_with_hyphen = false;
            } else {
                return false;
            }
            domain_label_length += 1;
            if domain_label_length > 63 {
                return false;
            }
        }

        in_domain && domain_label_length > 0 && !domain_ends_with_hyphen
    }

    fn is_ipv4(value: &str) -> bool {
        let mut component_count = 0;
        for component in value.split('.') {
            component_count += 1;
            if component_count > 4
                || component.is_empty()
                || (component.len() > 1 && component.starts_with('0'))
                || !component.bytes().all(|byte| byte.is_ascii_digit())
                || component.parse::<u8>().is_err()
            {
                return false;
            }
        }
        component_count == 4
    }

    fn is_ipv6(value: &str) -> bool {
        value.parse::<Ipv6Addr>().is_ok()
    }

    fn is_date_time(value: &str) -> bool {
        let Some(separator) = value.find(['T', 't']) else {
            return false;
        };
        let date = &value[..separator];
        let time_zone = &value[separator + 1..];
        let Some((year, month, day)) = Self::date(date) else {
            return false;
        };
        let timezone_start = time_zone
            .char_indices()
            .find(|(_, character)| matches!(character, '+' | '-'))
            .map(|(index, _)| index)
            .or_else(|| time_zone.find(['Z', 'z']))
            .unwrap_or(time_zone.len());
        let time = &time_zone[..timezone_start];
        let zone = &time_zone[timezone_start..];
        if !Self::timezone(zone) {
            return false;
        }
        let mut pieces = time.split(':');
        let (Some(hour), Some(minute), Some(seconds)) =
            (pieces.next(), pieces.next(), pieces.next())
        else {
            return false;
        };
        if pieces.next().is_some() || hour.len() != 2 || minute.len() != 2 {
            return false;
        }
        let Some(hour) = hour.parse::<u8>().ok() else {
            return false;
        };
        let Some(minute) = minute.parse::<u8>().ok() else {
            return false;
        };
        let has_fraction = seconds.contains('.');
        let (seconds, fraction) = seconds.split_once('.').unwrap_or((seconds, ""));
        let Some(seconds) = seconds.parse::<u8>().ok() else {
            return false;
        };
        let valid_fraction = !has_fraction
            || (!fraction.is_empty() && fraction.bytes().all(|byte| byte.is_ascii_digit()));
        valid_fraction
            && hour <= 23
            && minute <= 59
            && seconds <= 60
            && year >= 1
            && month >= 1
            && day >= 1
    }

    fn date(value: &str) -> Option<(u16, u8, u8)> {
        let mut pieces = value.split('-');
        let (year, month, day) = (pieces.next()?, pieces.next()?, pieces.next()?);
        if pieces.next().is_some() || year.len() != 4 || month.len() != 2 || day.len() != 2 {
            return None;
        }
        let year = year.parse::<u16>().ok()?;
        let month = month.parse::<u8>().ok()?;
        let day = day.parse::<u8>().ok()?;
        let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
        let max_day = match month {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 if leap => 29,
            2 => 28,
            _ => return None,
        };
        (day > 0 && day <= max_day).then_some((year, month, day))
    }

    fn timezone(value: &str) -> bool {
        if matches!(value, "Z" | "z") {
            return true;
        }
        let Some(offset) = value.strip_prefix(['+', '-']) else {
            return false;
        };
        let Some((hour, minute)) = offset.split_once(':') else {
            return false;
        };
        hour.len() == 2
            && minute.len() == 2
            && hour.parse::<u8>().is_ok_and(|hour| hour <= 23)
            && minute.parse::<u8>().is_ok_and(|minute| minute <= 59)
    }

    fn is_uri(value: &str) -> bool {
        let Some((scheme, rest)) = value.split_once(':') else {
            return false;
        };
        let mut scheme_bytes = scheme.bytes();
        let valid_scheme = scheme_bytes
            .next()
            .is_some_and(|byte| byte.is_ascii_alphabetic())
            && scheme_bytes
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'.' | b'-'));
        valid_scheme
            && !rest.is_empty()
            && value.bytes().all(Self::is_uri_byte)
            && Self::valid_percent_encoding(value)
    }

    fn is_uri_byte(byte: u8) -> bool {
        byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'.'
                    | b'_'
                    | b'~'
                    | b':'
                    | b'/'
                    | b'?'
                    | b'#'
                    | b'['
                    | b']'
                    | b'@'
                    | b'!'
                    | b'$'
                    | b'&'
                    | b'\''
                    | b'('
                    | b')'
                    | b'*'
                    | b'+'
                    | b','
                    | b';'
                    | b'='
                    | b'%'
            )
    }

    fn valid_percent_encoding(value: &str) -> bool {
        let bytes = value.as_bytes();
        let mut index = 0;
        while index < bytes.len() {
            if bytes[index] == b'%' {
                let Some(pair) = bytes.get(index + 1..index + 3) else {
                    return false;
                };
                if !pair.iter().all(u8::is_ascii_hexdigit) {
                    return false;
                }
                index += 3;
            } else {
                index += 1;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use std::hash::{BuildHasher, RandomState};

    use serde_json::{Value, from_str, json};

    use super::{JsonValueEquality, SchemaValueHash};

    #[test]
    fn unique_items_hash_agrees_with_profile_equality() {
        let hasher = RandomState::new();
        let equal_pairs = [
            (json!(1), json!(1.0)),
            (json!(-0.0), json!(0.0)),
            (
                from_str::<Value>(r#"{"outer":{"b":2,"a":[1.0]}}"#)
                    .expect("first nested object parses"),
                from_str::<Value>(r#"{"outer":{"a":[1],"b":2}}"#)
                    .expect("second nested object parses"),
            ),
            (json!([1, {"a": true}]), json!([1.0, {"a": true}])),
        ];

        for (left, right) in equal_pairs {
            assert!(JsonValueEquality::matches(&left, &right));
            assert_eq!(
                hasher.hash_one(SchemaValueHash::new(&left, &hasher)),
                hasher.hash_one(SchemaValueHash::new(&right, &hasher))
            );
        }
    }
}
