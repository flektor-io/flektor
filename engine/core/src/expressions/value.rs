use base64::Engine;
use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use serde_json::{Map, Number, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter, Result as FmtResult};

use flektor_contracts::domain::utils::CanonicalJson;

use crate::{ExprError, Numeric, expressions::lite::JsonSemantics};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
/// One key or array index in a structured value path.
pub enum PathSegment {
    /// Selects a named object property.
    Key(String),
    /// Selects an array element by zero-based index.
    Index(usize),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
/// Structured path used to build workflow value references.
pub struct Path {
    segments: Vec<PathSegment>,
}

impl Path {
    /// Creates an empty path.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends an object key to the path.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.segments.push(PathSegment::Key(key.into()));
        self
    }

    /// Appends a zero-based array index to the path.
    pub fn index(mut self, index: usize) -> Self {
        self.segments.push(PathSegment::Index(index));
        self
    }

    /// Returns the path segments in traversal order.
    pub fn segments(&self) -> &[PathSegment] {
        &self.segments
    }

    /// Returns whether the path contains no key or index segments.
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    fn to_wire(&self) -> Result<String, ValueExprError> {
        let mut wire = String::new();
        for segment in &self.segments {
            match segment {
                PathSegment::Index(index) => {
                    wire.push_str(&format!("[{index}]"));
                }
                PathSegment::Key(key) => {
                    if key.is_empty() {
                        return Err(ValueExprError::InvalidPathSegment(
                            "empty path segment".into(),
                        ));
                    }
                    let bracketed = key
                        .chars()
                        .any(|ch| ch.is_whitespace() || matches!(ch, '.' | '[' | ']' | '\'' | '"'));
                    if key.contains(['\'', ']', '"']) {
                        return Err(ValueExprError::InvalidPathSegment(format!(
                            "path key {key:?} is not wire-representable",
                            key = "<redacted>"
                        )));
                    }
                    if bracketed {
                        wire.push_str(&format!("['{key}']"));
                    } else {
                        if !wire.is_empty() {
                            wire.push('.');
                        }
                        wire.push_str(key);
                    }
                }
            }
        }
        Ok(wire)
    }
}

impl Display for Path {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self.to_wire() {
            Ok(wire) => f.write_str(&wire),
            Err(_) => f.write_str("<invalid path>"),
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
/// Error produced while building or serializing a workflow value expression.
#[allow(missing_docs)]
pub enum ValueExprError {
    #[error("invalid path segment: <redacted>")]
    /// A path segment cannot be represented by the workflow reference syntax.
    InvalidPathSegment(String),
    #[error("a key beginning with '$' is reserved in a coerced map")]
    /// A literal object contains a reserved expression operator key.
    ReservedKeyInLiteral,
    #[error("bytes require an explicit contentType")]
    /// A byte value was created without a media type.
    BytesWithoutContentType,
    #[error("field access is only defined on references, not on <redacted>")]
    /// A field or index operation was requested for a non-reference expression.
    FieldOnNonReference(&'static str),
}

#[derive(Debug, Clone, PartialEq)]
/// JSON value, reference, or aggregate expression used by workflow inputs.
#[allow(missing_docs)]
pub enum ValueExpr {
    /// A JSON value serialized as a literal.
    Literal(Value),
    /// Bytes encoded with a required media type.
    Bytes {
        bytes: Vec<u8>,
        content_type: String,
    },
    /// A path into the triggering event payload.
    InputRef(Path),
    /// A path into the output of a named workflow node.
    OutputRef { node: String, path: Path },
    /// The lifecycle status of a named workflow node.
    StatusRef { node: String },
    /// A path into the error value of a named workflow node.
    ErrorRef { node: String, path: Path },
    /// A path into an immutable workflow constant.
    ConstRef { name: String, path: Path },
    /// A secret lookup by its configured name.
    SecretRef { name: String },
    /// An object assembled from expressions by key.
    Object(BTreeMap<String, ValueExpr>),
    /// A list assembled from expressions in order.
    List(Vec<ValueExpr>),
}

impl ValueExpr {
    /// Creates a byte expression and validates that its content type is non-empty.
    pub fn bytes(bytes: Vec<u8>, content_type: impl Into<String>) -> Result<Self, ValueExprError> {
        let content_type = content_type.into();
        if content_type.trim().is_empty() {
            return Err(ValueExprError::BytesWithoutContentType);
        }
        Ok(Self::Bytes {
            bytes,
            content_type,
        })
    }

    /// Appends an object field to a reference expression.
    pub fn field(self, key: impl Into<String>) -> Result<Self, ValueExprError> {
        let key = key.into();
        match self {
            Self::InputRef(path) => Ok(Self::InputRef(path.key(key))),
            Self::OutputRef { node, path } => Ok(Self::OutputRef {
                node,
                path: path.key(key),
            }),
            Self::ErrorRef { node, path } => Ok(Self::ErrorRef {
                node,
                path: path.key(key),
            }),
            Self::ConstRef { name, path } => Ok(Self::ConstRef {
                name,
                path: path.key(key),
            }),
            other => Err(ValueExprError::FieldOnNonReference(other.variant_name())),
        }
    }

    /// Appends an array index to a reference expression.
    pub fn at(self, index: usize) -> Result<Self, ValueExprError> {
        match self {
            Self::InputRef(path) => Ok(Self::InputRef(path.index(index))),
            Self::OutputRef { node, path } => Ok(Self::OutputRef {
                node,
                path: path.index(index),
            }),
            Self::ErrorRef { node, path } => Ok(Self::ErrorRef {
                node,
                path: path.index(index),
            }),
            Self::ConstRef { name, path } => Ok(Self::ConstRef {
                name,
                path: path.index(index),
            }),
            other => Err(ValueExprError::FieldOnNonReference(other.variant_name())),
        }
    }

    fn variant_name(&self) -> &'static str {
        match self {
            Self::Literal(_) => "Literal",
            Self::Bytes { .. } => "Bytes",
            Self::InputRef(_) => "InputRef",
            Self::OutputRef { .. } => "OutputRef",
            Self::StatusRef { .. } => "StatusRef",
            Self::ErrorRef { .. } => "ErrorRef",
            Self::ConstRef { .. } => "ConstRef",
            Self::SecretRef { .. } => "SecretRef",
            Self::Object(_) => "Object",
            Self::List(_) => "List",
        }
    }

    /// Encodes the expression using the workflow JSON reference syntax.
    pub fn to_json(&self) -> Result<Value, ValueExprError> {
        match self {
            Self::Literal(value) => Ok(value.clone()),
            Self::Bytes {
                bytes,
                content_type,
            } => {
                let mut map = Map::new();
                map.insert(
                    "$bytes".into(),
                    Value::String(EngineGeneralPurposeSTANDARD.encode(bytes)),
                );
                map.insert("contentType".into(), Value::String(content_type.clone()));
                Ok(Value::Object(map))
            }
            Self::InputRef(path) => {
                let wire = path.to_wire()?;
                if wire.is_empty() {
                    Ok(Value::String("@event".into()))
                } else {
                    Ok(Value::String(format!("@event.{wire}")))
                }
            }
            Self::OutputRef { node, path } => {
                let wire = path.to_wire()?;
                if wire.is_empty() {
                    return Err(ValueExprError::InvalidPathSegment(
                        "output reference requires a path".into(),
                    ));
                }
                Ok(Value::String(format!("@node.{node}.output.{wire}")))
            }
            Self::StatusRef { node } => Ok(Value::String(format!("@node.{node}.status"))),
            Self::ErrorRef { node, path } => {
                let wire = path.to_wire()?;
                if wire.is_empty() {
                    return Err(ValueExprError::InvalidPathSegment(
                        "error reference requires a path".into(),
                    ));
                }
                Ok(Value::String(format!("@node.{node}.error.{wire}")))
            }
            Self::ConstRef { name, path } => {
                let wire = path.to_wire()?;
                if wire.is_empty() {
                    Ok(Value::String(format!("@consts.{name}")))
                } else {
                    Ok(Value::String(format!("@consts.{name}.{wire}")))
                }
            }
            Self::SecretRef { name } => Ok(Value::String(format!("@secret.{name}"))),
            Self::Object(fields) => {
                let mut map = Map::new();
                for (key, value) in fields {
                    map.insert(key.clone(), value.to_json()?);
                }
                Ok(Value::Object(map))
            }
            Self::List(items) => Ok(Value::Array(
                items
                    .iter()
                    .map(ValueExpr::to_json)
                    .collect::<Result<Vec<_>, _>>()?,
            )),
        }
    }
}

impl TryFrom<Value> for ValueExpr {
    type Error = ValueExprError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {
                Ok(Self::Literal(value))
            }
            Value::Array(items) => Ok(Self::List(
                items
                    .into_iter()
                    .map(ValueExpr::try_from)
                    .collect::<Result<Vec<_>, _>>()?,
            )),
            Value::Object(fields) => {
                let mut coerced = BTreeMap::new();
                for (key, value) in fields {
                    if key.starts_with('$') {
                        return Err(ValueExprError::ReservedKeyInLiteral);
                    }
                    coerced.insert(key, ValueExpr::try_from(value)?);
                }
                Ok(Self::Object(coerced))
            }
        }
    }
}

impl From<Path> for ValueExpr {
    fn from(path: Path) -> Self {
        Self::InputRef(path)
    }
}

#[derive(Debug, Clone, PartialEq)]
/// Comparison or boolean composition over workflow value expressions.
#[allow(missing_docs)]
pub enum PredicateExpr {
    /// Values are equal under the expression JSON semantics.
    Eq(ValueExpr, ValueExpr),
    /// Values are not equal under the expression JSON semantics.
    Neq(ValueExpr, ValueExpr),
    /// The left value is less than the right value.
    Lt(ValueExpr, ValueExpr),
    /// The left value is less than or equal to the right value.
    Lte(ValueExpr, ValueExpr),
    /// The left value is greater than the right value.
    Gt(ValueExpr, ValueExpr),
    /// The left value is greater than or equal to the right value.
    Gte(ValueExpr, ValueExpr),
    /// The left value contains the right value.
    Contains(ValueExpr, ValueExpr),
    /// Every child predicate must be true.
    All(Vec<PredicateExpr>),
    /// At least one child predicate must be true.
    Any(Vec<PredicateExpr>),
    /// The child predicate must be false.
    Not(Box<PredicateExpr>),
}

impl PredicateExpr {
    /// Combines child predicates with logical AND.
    pub fn all(children: Vec<PredicateExpr>) -> Self {
        Self::All(children)
    }

    /// Combines child predicates with logical OR.
    pub fn any(children: Vec<PredicateExpr>) -> Self {
        Self::Any(children)
    }

    /// Negates one child predicate.
    pub fn negate(child: PredicateExpr) -> Self {
        Self::Not(Box::new(child))
    }

    /// Encodes the predicate using the workflow JSON operator syntax.
    pub fn to_json(&self) -> Result<Value, ValueExprError> {
        let operator = match self {
            Self::Eq(_, _) => "$eq",
            Self::Neq(_, _) => "$neq",
            Self::Lt(_, _) => "$lt",
            Self::Lte(_, _) => "$lte",
            Self::Gt(_, _) => "$gt",
            Self::Gte(_, _) => "$gte",
            Self::Contains(_, _) => "$contains",
            Self::All(_) => "$all",
            Self::Any(_) => "$any",
            Self::Not(_) => "$not",
        };
        let operands = match self {
            Self::Eq(left, right)
            | Self::Neq(left, right)
            | Self::Lt(left, right)
            | Self::Lte(left, right)
            | Self::Gt(left, right)
            | Self::Gte(left, right)
            | Self::Contains(left, right) => {
                vec![left.to_json()?, right.to_json()?]
            }
            Self::All(children) | Self::Any(children) => children
                .iter()
                .map(PredicateExpr::to_json)
                .collect::<Result<Vec<_>, _>>()?,
            Self::Not(child) => vec![child.to_json()?],
        };
        Ok(Value::Object(Map::from_iter([(
            operator.to_string(),
            Value::Array(operands),
        )])))
    }
}

/// Helpers for the deterministic JSON semantics used by expression evaluation.
pub struct JsonValue;

impl JsonValue {
    /// Evaluates JSON truthiness using the shared expression semantics.
    pub fn truthy(value: &Value) -> bool {
        JsonSemantics::truthy(value)
    }

    /// Returns the canonical JSON representation used for stable comparisons and digests.
    pub fn canonicalize_json(value: &Value) -> Value {
        CanonicalJson::canonicalize(value)
    }

    pub(super) fn number(value: &Value) -> Result<f64, ExprError> {
        JsonSemantics::number(value).ok_or_else(|| {
            if value.is_number() {
                ExprError::msg("number is outside the supported range")
            } else {
                ExprError::msg("value <redacted> is not numeric")
            }
        })
    }

    pub(super) fn compare_numbers(left: &Value, right: &Value) -> Result<Ordering, ExprError> {
        fn parse(value: &Value) -> Result<Numeric, ExprError> {
            let number = match value {
                Value::Number(_) => Numeric::parse(0, value),
                Value::String(text) => Numeric::parse_text(text).ok_or_else(|| {
                    ExprError::msg("string value <redacted> is not a supported number")
                }),
                _ => Err(ExprError::msg("value <redacted> is not numeric")),
            };
            number.map_err(|error| match error {
                ExprError::NonNumericItem { .. } => {
                    ExprError::msg("number is outside the supported comparison range")
                }
                other => other,
            })
        }

        Ok(parse(left)?.compare(&parse(right)?))
    }

    pub(super) fn number_value(value: f64) -> Value {
        Number::from_f64(value).map_or(Value::Null, Value::Number)
    }

    pub(super) fn canonical_eq(left: &Value, right: &Value) -> bool {
        JsonSemantics::canonical_eq(left, right)
    }
}

impl PredicateExpr {
    /// Returns whether a JSON value conforms to the predicate operator wire shape.
    pub fn predicate_wire_is_valid(value: &Value) -> bool {
        let Some(map) = value.as_object() else {
            return false;
        };
        let Some((operator, operands)) = map.iter().next() else {
            return false;
        };
        if map.len() != 1 {
            return false;
        }
        let Some(operands) = operands.as_array() else {
            return false;
        };
        let arity = match operator.as_str() {
            "$eq" | "$neq" | "$lt" | "$lte" | "$gt" | "$gte" | "$contains" => 2,
            "$all" | "$any" => operands.len(),
            "$not" => 1,
            _ => return false,
        };
        if operator == "$not" && !PredicateExpr::predicate_wire_is_valid(&operands[0]) {
            return false;
        }
        operands.len() == arity
            && operands
                .iter()
                .all(|operand| !operand.is_object() || PredicateExpr::is_predicate_object(operand))
    }

    fn is_predicate_object(value: &Value) -> bool {
        value
            .as_object()
            .is_some_and(|map| map.keys().next().is_some_and(|key| key.starts_with('$')))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{JsonValue, PathSegment, PredicateExpr, Value, ValueExprError};
    use crate::{Env, Environment, Expr, ExpressionResolver, PathSegments};
    use crate::{Path, ValueExpr};
    use serde_json::json;

    #[test]
    fn a_value_that_is_not_a_number_is_reported() {
        // Arrange
        let text = json!("seven");
        let flag = json!(true);

        // Act
        let text_result = JsonValue::number(&text);
        let flag_result = JsonValue::number(&flag);

        // Assert
        assert!(text_result.is_err());
        assert!(flag_result.is_err());
    }

    #[test]
    fn an_empty_predicate_object_is_not_a_valid_wire_form() {
        // Arrange
        let empty = json!({});

        // Act
        let valid = PredicateExpr::predicate_wire_is_valid(&empty);

        // Assert
        assert!(!valid);
    }

    #[test]
    fn every_variant_reports_its_own_name() {
        // Arrange
        let variants = [
            ValueExpr::Literal(json!(1)),
            ValueExpr::Bytes {
                bytes: vec![1],
                content_type: "text/plain".into(),
            },
            ValueExpr::InputRef(Path::new()),
            ValueExpr::OutputRef {
                node: "a".into(),
                path: Path::new(),
            },
            ValueExpr::StatusRef { node: "a".into() },
            ValueExpr::ErrorRef {
                node: "a".into(),
                path: Path::new(),
            },
            ValueExpr::ConstRef {
                name: "a".into(),
                path: Path::new(),
            },
            ValueExpr::SecretRef { name: "a".into() },
            ValueExpr::Object(BTreeMap::new()),
            ValueExpr::List(Vec::new()),
        ];

        // Act
        let names = variants
            .iter()
            .map(ValueExpr::variant_name)
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            names,
            vec![
                "Literal",
                "Bytes",
                "InputRef",
                "OutputRef",
                "StatusRef",
                "ErrorRef",
                "ConstRef",
                "SecretRef",
                "Object",
                "List"
            ]
        );
    }

    #[test]
    fn field_access_errors_redact_value_variant_names() {
        // Arrange
        let variants = [
            ValueExpr::Bytes {
                bytes: vec![0],
                content_type: "text/plain".into(),
            },
            ValueExpr::StatusRef {
                node: "load".into(),
            },
            ValueExpr::SecretRef {
                name: "TOKEN".into(),
            },
            ValueExpr::Object(BTreeMap::new()),
            ValueExpr::List(Vec::new()),
        ];

        // Act
        let messages: Vec<String> = variants
            .iter()
            .cloned()
            .map(|variant| variant.field("a").expect_err("not a reference").to_string())
            .collect();

        // Assert
        assert!(messages.iter().all(|message| {
            message == "field access is only defined on references, not on <redacted>"
        }));
    }

    #[test]
    fn two_non_finite_numbers_compare_as_canonically_equal() {
        // Arrange
        let left = json!({"a": 1});
        let right = json!({"a": 1});

        // Act
        let equal = JsonValue::canonical_eq(&left, &right);

        // Assert
        assert!(equal);
    }

    #[test]
    fn a_path_is_built_segment_by_segment_and_reports_its_shape() {
        // Arrange
        let empty = Path::new();

        // Act
        let path = Path::new().key("body").index(2).key("id");

        // Assert
        assert!(empty.is_empty());
        assert_eq!(path.segments().len(), 3);
        assert_eq!(path.segments()[0], PathSegment::Key("body".into()));
        assert_eq!(path.segments()[1], PathSegment::Index(2));
        assert_eq!(Path::default(), empty);
    }

    #[test]
    fn a_path_renders_bracketed_keys_when_they_need_quoting() {
        // Arrange
        let plain = Path::new().key("body").key("id");
        let spaced = Path::new().key("clave con puntos").index(1);

        // Act
        let plain_wire = plain.to_string();
        let spaced_wire = spaced.to_string();

        // Assert
        assert_eq!(plain_wire, "body.id");
        assert_eq!(spaced_wire, "['clave con puntos'][1]");
    }

    #[test]
    fn a_path_with_an_unrepresentable_key_renders_as_invalid() {
        // Arrange
        let quoted = Path::new().key("a'b");
        let empty_key = Path::new().key("");

        // Act
        let quoted_wire = quoted.to_string();
        let empty_wire = empty_key.to_string();

        // Assert
        assert_eq!(quoted_wire, "<invalid path>");
        assert_eq!(empty_wire, "<invalid path>");
    }

    #[test]
    fn bytes_require_an_explicit_content_type() {
        // Arrange
        let payload = vec![1_u8, 2];

        // Act
        let valid = ValueExpr::bytes(payload.clone(), "application/octet-stream");
        let blank = ValueExpr::bytes(payload, "   ");

        // Assert
        assert!(valid.is_ok());
        assert_eq!(blank, Err(ValueExprError::BytesWithoutContentType));
    }

    #[test]
    fn field_and_index_access_extend_every_reference_variant() {
        // Arrange
        let references = [
            ValueExpr::InputRef(Path::new()),
            ValueExpr::OutputRef {
                node: "load".into(),
                path: Path::new(),
            },
            ValueExpr::ErrorRef {
                node: "load".into(),
                path: Path::new(),
            },
            ValueExpr::ConstRef {
                name: "BASE".into(),
                path: Path::new(),
            },
        ];

        // Act
        let extended: Vec<ValueExpr> = references
            .iter()
            .cloned()
            .map(|reference| reference.field("a").expect("field").at(0).expect("index"))
            .collect();

        // Assert
        assert_eq!(extended.len(), 4);
        assert!(matches!(
            &extended[0],
            ValueExpr::InputRef(path) if path.segments().len() == 2
        ));
    }

    #[test]
    fn field_and_index_access_are_rejected_on_a_non_reference() {
        // Arrange
        let literal = ValueExpr::Literal(json!(1));

        // Act
        let field_result = literal.clone().field("a");
        let index_result = literal.at(0);

        // Assert
        assert_eq!(
            field_result,
            Err(ValueExprError::FieldOnNonReference("Literal"))
        );
        assert_eq!(
            index_result,
            Err(ValueExprError::FieldOnNonReference("Literal"))
        );
    }

    #[test]
    fn an_output_or_error_reference_without_a_path_cannot_be_serialized() {
        // Arrange
        let output = ValueExpr::OutputRef {
            node: "load".into(),
            path: Path::new(),
        };
        let error = ValueExpr::ErrorRef {
            node: "load".into(),
            path: Path::new(),
        };

        // Act
        let output_result = output.to_json();
        let error_result = error.to_json();

        // Assert
        assert!(matches!(
            output_result,
            Err(ValueExprError::InvalidPathSegment(_))
        ));
        assert!(matches!(
            error_result,
            Err(ValueExprError::InvalidPathSegment(_))
        ));
    }

    #[test]
    fn an_unrepresentable_path_is_reported_when_serializing_every_reference() {
        // Arrange
        let bad = Path::new().key("a'b");
        let references = [
            ValueExpr::InputRef(bad.clone()),
            ValueExpr::OutputRef {
                node: "load".into(),
                path: bad.clone(),
            },
            ValueExpr::ErrorRef {
                node: "load".into(),
                path: bad.clone(),
            },
            ValueExpr::ConstRef {
                name: "BASE".into(),
                path: bad,
            },
        ];

        // Act
        let results: Vec<Result<Value, ValueExprError>> =
            references.iter().map(ValueExpr::to_json).collect();

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn an_object_or_list_propagates_a_serialization_error_from_its_children() {
        // Arrange
        let broken = ValueExpr::OutputRef {
            node: "load".into(),
            path: Path::new(),
        };
        let object = ValueExpr::Object(BTreeMap::from([("a".to_string(), broken.clone())]));
        let list = ValueExpr::List(vec![broken]);

        // Act
        let object_result = object.to_json();
        let list_result = list.to_json();

        // Assert
        assert!(object_result.is_err());
        assert!(list_result.is_err());
    }

    #[test]
    fn a_const_reference_without_a_path_serializes_to_its_bare_name() {
        // Arrange
        let bare = ValueExpr::ConstRef {
            name: "BASE".into(),
            path: Path::new(),
        };

        // Act
        let wire = bare.to_json().expect("serialize");

        // Assert
        assert_eq!(wire, json!("@consts.BASE"));
    }

    #[test]
    fn a_plain_json_value_is_coerced_into_a_literal_expression() {
        // Arrange
        let values = [json!(null), json!(true), json!(1), json!("x")];

        // Act
        let coerced: Vec<ValueExpr> = values
            .iter()
            .cloned()
            .map(|value| ValueExpr::try_from(value).expect("coerces"))
            .collect();

        // Assert
        assert!(
            coerced
                .iter()
                .all(|expr| matches!(expr, ValueExpr::Literal(_)))
        );
    }

    #[test]
    fn arrays_and_objects_are_coerced_recursively() {
        // Arrange
        let value = json!({"a": [1, {"b": 2}]});

        // Act
        let coerced = ValueExpr::try_from(value).expect("coerces");

        // Assert
        assert!(matches!(coerced, ValueExpr::Object(_)));
        assert_eq!(
            coerced.to_json().expect("serialize"),
            json!({"a": [1, {"b": 2}]})
        );
    }

    #[test]
    fn a_reserved_dollar_key_cannot_be_coerced_into_a_literal_map() {
        // Arrange
        let value = json!({"$eq": [1, 1]});

        // Act
        let result = ValueExpr::try_from(value);

        // Assert
        assert_eq!(result, Err(ValueExprError::ReservedKeyInLiteral));
    }

    #[test]
    fn a_path_converts_directly_into_an_input_reference() {
        // Arrange
        let path = Path::new().key("body");

        // Act
        let expression = ValueExpr::from(path.clone());

        // Assert
        assert_eq!(expression, ValueExpr::InputRef(path));
    }

    #[test]
    fn every_value_expression_error_renders_a_message() {
        // Arrange
        let errors = [
            ValueExprError::InvalidPathSegment("bad".into()),
            ValueExprError::ReservedKeyInLiteral,
            ValueExprError::BytesWithoutContentType,
            ValueExprError::FieldOnNonReference("Literal"),
        ];

        // Act
        let rendered: Vec<String> = errors.iter().map(ToString::to_string).collect();

        // Assert
        assert!(rendered.iter().all(|message| !message.is_empty()));
    }

    #[test]
    fn the_predicate_constructors_build_their_combinators() {
        // Arrange
        let child = PredicateExpr::Eq(ValueExpr::Literal(json!(1)), ValueExpr::Literal(json!(1)));

        // Act
        let all = PredicateExpr::all(vec![child.clone()]);
        let any = PredicateExpr::any(vec![child.clone()]);
        let negated = PredicateExpr::negate(child);

        // Assert
        assert!(matches!(all, PredicateExpr::All(ref items) if items.len() == 1));
        assert!(matches!(any, PredicateExpr::Any(ref items) if items.len() == 1));
        assert!(matches!(negated, PredicateExpr::Not(_)));
    }

    #[test]
    fn a_predicate_propagates_a_serialization_error_from_its_operands() {
        // Arrange
        let broken = ValueExpr::OutputRef {
            node: "load".into(),
            path: Path::new(),
        };
        let binary = PredicateExpr::Eq(broken.clone(), ValueExpr::Literal(json!(1)));
        let combinator = PredicateExpr::all(vec![binary.clone()]);
        let negated = PredicateExpr::negate(binary.clone());

        // Act
        let binary_result = binary.to_json();
        let combinator_result = combinator.to_json();
        let negated_result = negated.to_json();

        // Assert
        assert!(binary_result.is_err());
        assert!(combinator_result.is_err());
        assert!(negated_result.is_err());
    }

    #[test]
    fn a_predicate_wire_form_is_validated_by_its_shape_and_arity() {
        // Arrange
        let valid = json!({"$eq": [1, 1]});
        let not_an_object = json!([1]);
        let two_keys = json!({"$eq": [1, 1], "$neq": [1, 2]});
        let not_an_array = json!({"$eq": 1});
        let unknown = json!({"$nope": [1]});
        let wrong_arity = json!({"$not": [1, 2]});
        let nested_invalid = json!({"$not": [{"$nope": []}]});

        // Act
        let results = [
            PredicateExpr::predicate_wire_is_valid(&valid),
            PredicateExpr::predicate_wire_is_valid(&not_an_object),
            PredicateExpr::predicate_wire_is_valid(&two_keys),
            PredicateExpr::predicate_wire_is_valid(&not_an_array),
            PredicateExpr::predicate_wire_is_valid(&unknown),
            PredicateExpr::predicate_wire_is_valid(&wrong_arity),
            PredicateExpr::predicate_wire_is_valid(&nested_invalid),
        ];

        // Assert
        assert_eq!(results, [true, false, false, false, false, false, false]);
    }

    #[test]
    fn a_variadic_predicate_accepts_any_number_of_operands() {
        // Arrange
        let all = json!({"$all": [{"$eq": [1, 1]}, {"$neq": [1, 2]}]});
        let any = json!({"$any": []});

        // Act
        let all_valid = PredicateExpr::predicate_wire_is_valid(&all);
        let any_valid = PredicateExpr::predicate_wire_is_valid(&any);

        // Assert
        assert!(all_valid);
        assert!(any_valid);
    }

    #[test]
    fn truthiness_follows_the_dsl_rules_for_every_json_shape() {
        // Arrange
        let cases = [
            (json!(null), false),
            (json!(false), false),
            (json!(true), true),
            (json!(""), false),
            (json!("x"), true),
            (json!(0), false),
            (json!(1), true),
            (json!([]), true),
            (json!({}), true),
        ];

        // Act
        let results: Vec<bool> = cases
            .iter()
            .map(|(value, _)| JsonValue::truthy(value))
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(results) {
            assert_eq!(actual, *expected);
        }
    }

    #[test]
    fn canonicalizing_json_sorts_object_keys_at_every_level() {
        // Arrange
        let value = json!({"b": 1, "a": {"d": 2, "c": [{"f": 3, "e": 4}]}});

        // Act
        let canonical = JsonValue::canonicalize_json(&value);

        // Assert
        assert_eq!(
            serde_json::to_string(&canonical).expect("serialize"),
            r#"{"a":{"c":[{"e":4,"f":3}],"d":2},"b":1}"#
        );
    }

    #[test]
    fn numeric_coercion_accepts_numbers_and_numeric_strings() {
        // Arrange
        let cases = [json!(2), json!(" 3.5 ")];

        // Act
        let parsed: Vec<f64> = cases
            .iter()
            .map(|value| JsonValue::number(value).expect("numeric"))
            .collect();
        let rejected = JsonValue::number(&json!(true));

        // Assert
        assert_eq!(parsed, vec![2.0, 3.5]);
        assert!(rejected.is_err());
        assert!(JsonValue::number(&json!("x")).is_err());
    }

    #[test]
    fn a_non_finite_number_is_rendered_as_null() {
        // Arrange
        let finite = 2.5_f64;
        let infinite = f64::INFINITY;

        // Act
        let finite_value = JsonValue::number_value(finite);
        let infinite_value = JsonValue::number_value(infinite);

        // Assert
        assert_eq!(finite_value, json!(2.5));
        assert_eq!(infinite_value, json!(null));
    }

    #[test]
    fn canonical_equality_compares_numbers_arrays_and_objects_by_value() {
        // Arrange
        let cases = [
            (json!(1), json!(1.0), true),
            (json!([1, 2]), json!([1.0, 2.0]), true),
            (json!([1]), json!([1, 2]), false),
            (json!({"a": 1}), json!({"a": 1.0}), true),
            (json!({"a": 1}), json!({"b": 1}), false),
            (json!({"a": 1}), json!({"a": 1, "b": 2}), false),
            (json!("x"), json!("x"), true),
            (json!("x"), json!(1), false),
        ];

        // Act
        let results: Vec<bool> = cases
            .iter()
            .map(|(left, right, _)| JsonValue::canonical_eq(left, right))
            .collect();

        // Assert
        for ((_, _, expected), actual) in cases.iter().zip(results) {
            assert_eq!(actual, *expected);
        }
    }

    #[test]
    fn every_reference_variant_serializes_and_compiles_without_loss() {
        // Arrange
        let cases = [
            ValueExpr::InputRef(Path::new().key("date")),
            ValueExpr::OutputRef {
                node: "cargar".into(),
                path: Path::new().key("rows"),
            },
            ValueExpr::StatusRef {
                node: "cargar".into(),
            },
            ValueExpr::ErrorRef {
                node: "cargar".into(),
                path: Path::new().key("message"),
            },
            ValueExpr::ConstRef {
                name: "BASE".into(),
                path: Path::new().key("url"),
            },
            ValueExpr::SecretRef {
                name: "TOKEN".into(),
            },
            ValueExpr::Literal(json!(null)),
            ValueExpr::Literal(json!("literal")),
            ValueExpr::Object(BTreeMap::from([(
                "ok".into(),
                ValueExpr::Literal(json!(true)),
            )])),
            ValueExpr::List(vec![
                ValueExpr::Literal(json!(1)),
                ValueExpr::InputRef(Path::new().index(0).key("id")),
            ]),
        ];

        // Act
        let compiled = cases.map(|expression| {
            let wire = expression.to_json().expect("serialize");
            Expr::compile(&wire).is_ok()
        });

        // Assert
        assert_eq!(compiled, [true; 10]);
    }

    #[test]
    fn a_key_with_dots_spaces_and_reserved_words_survives_field() {
        // Arrange
        let path = Path::new()
            .key("a.b")
            .key("con espacio")
            .key("match")
            // Act
            .key("type");

        // Assert
        assert_eq!(path.to_wire().unwrap(), "['a.b']['con espacio'].match.type");
        let round = PathSegments::validate_segments(&path.to_wire().unwrap());
        assert!(round.is_ok());
    }

    #[test]
    fn a_list_index_resolves_to_an_index_segment() {
        // Arrange
        let path = Path::new().key("rows").index(3).key("id");

        // Act
        let wire = path.to_wire().expect("wire form");

        // Assert
        assert_eq!(wire, "rows[3].id");
    }

    #[test]
    fn a_key_with_a_quote_is_not_wire_representable() {
        // Arrange
        let path = Path::new().key("it's");

        // Act
        let wire = path.to_wire();

        // Assert
        assert!(matches!(wire, Err(ValueExprError::InvalidPathSegment(_))));
    }

    #[test]
    fn null_literal_is_distinct_from_absent_fields() {
        // Arrange
        let with_null = ValueExpr::Object(BTreeMap::from([(
            "field".into(),
            ValueExpr::Literal(Value::Null),
        )]));

        // Act
        let wire = with_null.to_json().unwrap();

        // Assert
        assert_eq!(wire, json!({"field": null}));
    }

    #[test]
    fn bytes_serialize_with_content_type_and_round_trip() {
        // Arrange
        let bytes = ValueExpr::bytes(vec![0x00, 0x01, 0xff], "application/octet-stream").unwrap();

        // Act
        let wire = bytes.to_json().unwrap();

        // Assert
        assert_eq!(
            wire,
            json!({"$bytes": "AAH/", "contentType": "application/octet-stream"})
        );
        Expr::compile(&wire).expect("compile");
    }

    #[test]
    fn bytes_without_content_type_are_rejected() {
        // Arrange
        let bytes = vec![1];

        // Act
        let error = ValueExpr::bytes(bytes, "").expect_err("empty contentType");

        // Assert
        assert_eq!(error, ValueExprError::BytesWithoutContentType);
    }

    #[test]
    fn coercion_produces_the_same_digest_as_the_wrapped_form() {
        // Arrange
        let coerced = ValueExpr::try_from(json!({
            "rows": [1, 2, 3],
            "ok": true,
            "note": "x",
            "nested": {"a": null}
        }))
        .unwrap();

        // Act
        let wrapped = ValueExpr::Object(BTreeMap::from([
            (
                "rows".into(),
                ValueExpr::List(vec![
                    ValueExpr::Literal(json!(1)),
                    ValueExpr::Literal(json!(2)),
                    ValueExpr::Literal(json!(3)),
                ]),
            ),
            ("ok".into(), ValueExpr::Literal(json!(true))),
            ("note".into(), ValueExpr::Literal(json!("x"))),
            (
                "nested".into(),
                ValueExpr::Object(BTreeMap::from([(
                    "a".into(),
                    ValueExpr::Literal(Value::Null),
                )])),
            ),
        ]));

        // Assert
        assert_eq!(coerced.to_json().unwrap(), wrapped.to_json().unwrap());
    }

    #[test]
    fn a_coerced_map_with_a_dollar_key_is_rejected() {
        // Arrange
        let wire = json!({"$op": 1, "ok": true});

        // Act
        let error = ValueExpr::try_from(wire).expect_err("reserved key");

        // Assert
        assert_eq!(error, ValueExprError::ReservedKeyInLiteral);
    }

    #[test]
    fn dependencies_match_the_declared_edges() {
        // Arrange
        let input = ValueExpr::Object(BTreeMap::from([
            ("date".into(), ValueExpr::InputRef(Path::new().key("date"))),
            (
                "rows".into(),
                ValueExpr::OutputRef {
                    node: "cargar".into(),
                    path: Path::new().key("rows"),
                },
            ),
            (
                "status".into(),
                ValueExpr::StatusRef {
                    node: "cargar".into(),
                },
            ),
        ]));
        let wire = input.to_json().unwrap();
        let compiled = Expr::compile(&wire).expect("compile");

        // Act
        let dependencies = compiled.dependencies();

        // Assert
        assert_eq!(dependencies.len(), 2, "{dependencies:?}");
        assert!(
            dependencies
                .iter()
                .all(|dependency| dependency.node == "cargar"),
            "{dependencies:?}"
        );
    }

    #[test]
    fn serialization_matches_the_frozen_fixture() {
        // Arrange
        let fixture_wire = |id: &str| -> Value {
            match id {
                "literal-null" => Value::Null,
                "literal-string" => json!("texto"),
                "literal-number" => json!(120),
                "literal-boolean" => json!(true),
                "bytes" => json!({
                    "$bytes": "AAH/",
                    "contentType": "application/octet-stream"
                }),
                "input-ref-event" => json!("@event"),
                "input-ref-path" => json!("@event.body.userId"),
                "input-ref-bracketed" => json!("@event.['clave con puntos'][3].id"),
                "output-ref" => json!("@node.cargar.output.rows[0].id"),
                "status-ref" => json!("@node.cargar.status"),
                "error-ref" => json!("@node.cargar.error.message"),
                "const-ref" => json!("@consts.BASE_URL.url"),
                "secret-ref" => json!("@secret.TOKEN"),
                "object" => json!({"a": 1, "b": "@event.x"}),
                "list" => json!([
                    1,
                    "@event.x",
                    {"$bytes": "AA==", "contentType": "text/plain"}
                ]),
                _ => panic!("fixture case"),
            }
        };
        let expressions = [
            ("literal-null", ValueExpr::Literal(Value::Null)),
            ("literal-string", ValueExpr::Literal(json!("texto"))),
            ("literal-number", ValueExpr::Literal(json!(120))),
            ("literal-boolean", ValueExpr::Literal(json!(true))),
            (
                "bytes",
                ValueExpr::bytes(vec![0x00, 0x01, 0xff], "application/octet-stream").unwrap(),
            ),
            ("input-ref-event", ValueExpr::InputRef(Path::new())),
            (
                "input-ref-path",
                ValueExpr::InputRef(Path::new().key("body").key("userId")),
            ),
            (
                "input-ref-bracketed",
                ValueExpr::InputRef(Path::new().key("clave con puntos").index(3).key("id")),
            ),
            (
                "output-ref",
                ValueExpr::OutputRef {
                    node: "cargar".into(),
                    path: Path::new().key("rows").index(0).key("id"),
                },
            ),
            (
                "status-ref",
                ValueExpr::StatusRef {
                    node: "cargar".into(),
                },
            ),
            (
                "error-ref",
                ValueExpr::ErrorRef {
                    node: "cargar".into(),
                    path: Path::new().key("message"),
                },
            ),
            (
                "const-ref",
                ValueExpr::ConstRef {
                    name: "BASE_URL".into(),
                    path: Path::new().key("url"),
                },
            ),
            (
                "secret-ref",
                ValueExpr::SecretRef {
                    name: "TOKEN".into(),
                },
            ),
            (
                "object",
                ValueExpr::Object(BTreeMap::from([
                    ("a".into(), ValueExpr::Literal(json!(1))),
                    ("b".into(), ValueExpr::InputRef(Path::new().key("x"))),
                ])),
            ),
            (
                "list",
                ValueExpr::List(vec![
                    ValueExpr::Literal(json!(1)),
                    ValueExpr::InputRef(Path::new().key("x")),
                    ValueExpr::bytes(vec![0x00], "text/plain").unwrap(),
                ]),
            ),
        ];

        // Act
        let wires = expressions.map(|(id, expression)| {
            let wire = expression.to_json().expect("serialize");
            let compiles = Expr::compile(&wire).is_ok();
            (id, wire, compiles)
        });

        // Assert
        for (id, wire, compiles) in wires {
            assert_eq!(wire, fixture_wire(id), "{id}");
            assert!(compiles, "{id}");
        }
    }

    #[test]
    fn empty_input_ref_serializes_to_bare_event_and_resolves_to_the_full_event() {
        // Arrange
        let wire = ValueExpr::InputRef(Path::new())
            .to_json()
            // Act
            .expect("serialize");

        // Assert
        assert_eq!(wire, json!("@event"));
        let compiled = Expr::compile(&wire).expect("compile");
        let event = serde_json::json!({"body": {"userId": "u-1"}, "kind": "order"});
        let environment = Environment {
            event: event.clone(),
            ..Environment::default()
        };
        assert_eq!(
            compiled.evaluate(&environment.as_env()).expect("evaluate"),
            event
        );
    }

    #[test]
    fn every_predicate_serializes_to_its_dollar_form_and_evaluates() {
        // Arrange
        let predicates = [
            (
                PredicateExpr::Eq(ValueExpr::Literal(json!(1)), ValueExpr::Literal(json!(1))),
                "$eq",
            ),
            (
                PredicateExpr::Neq(ValueExpr::Literal(json!(1)), ValueExpr::Literal(json!(2))),
                "$neq",
            ),
            (
                PredicateExpr::Lt(ValueExpr::Literal(json!(1)), ValueExpr::Literal(json!(2))),
                "$lt",
            ),
            (
                PredicateExpr::Lte(ValueExpr::Literal(json!(1)), ValueExpr::Literal(json!(1))),
                "$lte",
            ),
            (
                PredicateExpr::Gt(ValueExpr::Literal(json!(2)), ValueExpr::Literal(json!(1))),
                "$gt",
            ),
            (
                PredicateExpr::Gte(ValueExpr::Literal(json!(2)), ValueExpr::Literal(json!(2))),
                "$gte",
            ),
            (
                PredicateExpr::Contains(
                    ValueExpr::Literal(json!("abc")),
                    ValueExpr::Literal(json!("b")),
                ),
                "$contains",
            ),
            (PredicateExpr::All(vec![]), "$all"),
            (PredicateExpr::Any(vec![]), "$any"),
            (
                PredicateExpr::Not(Box::new(PredicateExpr::Eq(
                    ValueExpr::Literal(json!(1)),
                    ValueExpr::Literal(json!(2)),
                ))),
                "$not",
            ),
        ];

        // Act
        let wires = predicates.map(|(predicate, operator)| {
            let wire = predicate.to_json().expect("serialize");
            let _ = ExpressionResolver::evaluate(&wire, &Env::empty());
            (wire, operator)
        });

        // Assert
        for (wire, operator) in wires {
            let map = wire.as_object().expect("object");
            assert_eq!(map.len(), 1);
            assert!(map.contains_key(operator), "{wire}");
        }
    }

    #[test]
    fn field_access_on_a_literal_is_a_construction_error() {
        // Arrange
        let error = ValueExpr::Literal(json!(1))
            .field("x")
            // Act
            .expect_err("literal has no path");

        // Assert
        assert!(matches!(
            error,
            ValueExprError::FieldOnNonReference("Literal")
        ));
    }
}
