//! Typed operator authoring helpers over the neutral invocation contract.

use super::invocation::{Invocation, OperatorError, OperatorHandler, OperatorOutput};
use super::package::{EffectClass, EffectDeclaration, OperatorDescriptor, OperatorRegistration};
#[cfg(feature = "json-schema-derive")]
use crate::api::json_schema::{SchemaIssue, SchemaShape};
use async_trait::async_trait;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde::de::IntoDeserializer;
use serde_json::{Map, Value};
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

/// Stable error code returned when a typed operator output cannot be represented as JSON.
pub const OPERATOR_OUTPUT_SERIALIZATION_ERROR: &str = "FLEKTOR.OPERATOR.INVALID_OUTPUT";

/// A Rust operator with typed JSON input and output.
///
/// Implementations use static dispatch. [`TypedHandler`] adapts one implementation to the
/// transport-neutral [`OperatorHandler`] contract.
pub trait TypedOperator: Send + Sync + 'static {
    /// Input value decoded from the invocation's JSON object.
    type Input: DeserializeOwned + Send;
    /// Output value serialized into the invocation result.
    type Output: Serialize;

    /// Executes the operator with its typed input and the original invocation context.
    fn call(
        &self,
        input: Self::Input,
        invocation: &Invocation,
    ) -> impl Future<Output = Result<Self::Output, OperatorError>> + Send;
}

/// Adapts a [`TypedOperator`] to the existing dynamic invocation interface.
pub struct TypedHandler<T> {
    operator: T,
}

impl<T> TypedHandler<T> {
    /// Wraps a typed operator for use by a plugin package.
    pub fn new(operator: T) -> Self {
        Self { operator }
    }
}

#[async_trait]
impl<T> OperatorHandler for TypedHandler<T>
where
    T: TypedOperator,
{
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let input = invocation.decode_input()?;
        let output = self.operator.call(input, &invocation).await?;
        OperatorOutput::encode(&output)
    }
}

/// Adapts an asynchronous function to the dynamic invocation interface.
struct FunctionHandler<Run, Input> {
    run: Run,
    input: PhantomData<fn(Input)>,
}

#[async_trait]
impl<Run, Input, Output, Reply> OperatorHandler for FunctionHandler<Run, Input>
where
    Run: Fn(Input, Invocation) -> Reply + Send + Sync + 'static,
    Reply: Future<Output = Result<Output, OperatorError>> + Send,
    Input: DeserializeOwned + Send + 'static,
    Output: Serialize + Send,
{
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let input = invocation.decode_input()?;
        let output = (self.run)(input, invocation).await?;
        OperatorOutput::encode(&output)
    }
}

impl Invocation {
    fn decode_input<Input: DeserializeOwned>(&self) -> Result<Input, OperatorError> {
        serde_path_to_error::deserialize((&self.input).into_deserializer()).map_err(|error| {
            let path = error.path().to_string();
            let path = if path.is_empty() { "$" } else { path.as_str() };
            let mut mapped =
                OperatorError::invalid("operator input does not match its typed input definition");
            mapped
                .details
                .insert("path".into(), Value::String(path.into()));
            mapped
        })
    }
}

impl OperatorOutput {
    fn encode<Output: Serialize>(output: &Output) -> Result<Self, OperatorError> {
        let output = serde_json::to_value(output).map_err(|_| {
            OperatorError::new(
                OPERATOR_OUTPUT_SERIALIZATION_ERROR,
                "typed operator output could not be serialized",
            )
        })?;
        Ok(Self {
            output,
            ..Self::default()
        })
    }
}

impl OperatorRegistration {
    /// Registers an asynchronous function as an operation that a workflow can call.
    ///
    /// The input and output must be JSON objects. The effect is
    /// [`EffectClass::AtLeastOnce`] until [`with_effect`](Self::with_effect) declares that the
    /// function can run twice without a second effect.
    pub fn from_fn<Run, Input, Output, Reply>(kind: impl Into<String>, run: Run) -> Self
    where
        Run: Fn(Input, Invocation) -> Reply + Send + Sync + 'static,
        Reply: Future<Output = Result<Output, OperatorError>> + Send + 'static,
        Input: DeserializeOwned + Send + 'static,
        Output: Serialize + Send + 'static,
    {
        let kind = kind.into();
        let any_object = Map::from_iter([("type".to_owned(), Value::from("object"))]);
        let descriptor = OperatorDescriptor {
            label: kind.clone(),
            kind,
            schema_version: 1,
            config_schema: any_object.clone(),
            output_schema: any_object,
            graph_rules: Map::from_iter([("role".to_owned(), Value::from("task"))]),
            effect: Some(EffectDeclaration::fixed(EffectClass::AtLeastOnce)),
            ..OperatorDescriptor::default()
        };
        let handler = FunctionHandler {
            run,
            input: PhantomData,
        };
        Self::new(descriptor, Arc::new(handler))
    }

    /// Declares what happens outside the workflow when the operation runs twice.
    ///
    /// An [`EffectClass::IdempotentByKey`] function must send
    /// [`Invocation::idempotency_key`] to the external system.
    pub fn with_effect(mut self, effect: EffectClass) -> Self {
        self.descriptor.effect = Some(EffectDeclaration {
            key_placement: (effect == EffectClass::IdempotentByKey)
                .then(|| "invocation.idempotency_key".to_owned()),
            ..EffectDeclaration::fixed(effect)
        });
        self
    }

    /// Sets the text that explains the operation to its users.
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.descriptor.description = description.into();
        self
    }

    /// Checks the input and output of the operation against the schemas of their types.
    ///
    /// # Errors
    ///
    /// Returns the schema issues when a type needs a JSON Schema keyword outside the Flektor
    /// profile.
    #[cfg(feature = "json-schema-derive")]
    pub fn with_schemas<Input, Output>(mut self) -> Result<Self, Vec<SchemaIssue>>
    where
        Input: schemars::JsonSchema,
        Output: schemars::JsonSchema,
    {
        self.descriptor.config_schema = generated_schema::<Input>()?;
        self.descriptor.output_schema = generated_schema::<Output>()?;
        Ok(self)
    }
}

#[cfg(feature = "json-schema-derive")]
pub(super) fn generated_schema<T: schemars::JsonSchema>()
-> Result<Map<String, Value>, Vec<SchemaIssue>> {
    let schema = serde_json::to_value(schemars::schema_for!(T)).map_err(|_| {
        vec![SchemaIssue::new(
            "",
            "schema_generation_failed",
            "generated schema could not be serialized",
        )]
    })?;
    validate_generated_schema(schema)
}

#[cfg(feature = "json-schema-derive")]
fn validate_generated_schema(mut schema: Value) -> Result<Map<String, Value>, Vec<SchemaIssue>> {
    strip_profile_annotations(&mut schema);
    let Some(schema) = schema.as_object() else {
        return Err(vec![SchemaIssue::new(
            "",
            "invalid_generated_schema",
            "generated schema must be an object",
        )]);
    };
    SchemaShape::validate_document(schema)?;
    Ok(schema.clone())
}

#[cfg(feature = "json-schema-derive")]
fn strip_profile_annotations(schema: &mut Value) {
    match schema {
        Value::Object(object) => {
            object.remove("title");
            object.remove("description");
            for (keyword, value) in object.iter_mut() {
                match keyword.as_str() {
                    "$defs" | "properties" | "patternProperties" => {
                        if let Some(children) = value.as_object_mut() {
                            for child in children.values_mut() {
                                strip_profile_annotations(child);
                            }
                        }
                    }
                    "additionalProperties"
                    | "items"
                    | "contains"
                    | "propertyNames"
                    | "not"
                    | "if"
                    | "then"
                    | "else" => strip_profile_annotations(value),
                    "prefixItems" | "oneOf" | "anyOf" | "allOf" => {
                        if let Some(children) = value.as_array_mut() {
                            for child in children {
                                strip_profile_annotations(child);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                strip_profile_annotations(value);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::{OPERATOR_OUTPUT_SERIALIZATION_ERROR, TypedHandler, TypedOperator};
    use crate::api::neutral::{
        EffectClass, Invocation, OperatorError, OperatorHandler, OperatorRegistration,
    };
    use serde::ser::Error as SerializeError;
    use serde::{Deserialize, Serialize, Serializer};
    use serde_json::{Value, json};

    #[derive(Deserialize)]
    struct Input {
        count: u32,
    }

    struct Echo;

    impl TypedOperator for Echo {
        type Input = Input;
        type Output = u32;

        async fn call(
            &self,
            input: Self::Input,
            _invocation: &Invocation,
        ) -> Result<Self::Output, OperatorError> {
            Ok(input.count * 2)
        }
    }

    struct FailingSerializationOperator;

    struct RejectedOutput;

    impl Serialize for RejectedOutput {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            Err(<S::Error as SerializeError>::custom(
                "serialization rejected",
            ))
        }
    }

    impl TypedOperator for FailingSerializationOperator {
        type Input = Value;
        type Output = RejectedOutput;

        async fn call(
            &self,
            _input: Self::Input,
            _invocation: &Invocation,
        ) -> Result<Self::Output, OperatorError> {
            Ok(RejectedOutput)
        }
    }

    #[tokio::test]
    async fn a_function_becomes_an_operation_with_typed_input_and_output() {
        // Arrange
        let registration = OperatorRegistration::from_fn(
            "APP.MATH:DOUBLE",
            |input: Input, invocation: Invocation| async move {
                Ok(json!({"double": input.count * 2, "attempt": invocation.attempt}))
            },
        )
        .with_effect(EffectClass::Idempotent);

        // Act
        let output = registration
            .handler
            .invoke(Invocation {
                input: json!({"count": 21}),
                attempt: 2,
                ..Invocation::default()
            })
            .await
            .expect("function call");
        let rejected = registration
            .handler
            .invoke(Invocation {
                input: json!({"count": "many"}),
                ..Invocation::default()
            })
            .await
            .expect_err("wrong input type");

        // Assert
        assert_eq!(output.output, json!({"double": 42, "attempt": 2}));
        assert_eq!(rejected.details["path"], "count");
        let effect = registration.descriptor.effect.expect("declared effect");
        assert_eq!(effect.class, Some(EffectClass::Idempotent));
    }

    #[tokio::test]
    async fn typed_handler_deserializes_input_and_serializes_output() {
        let handler = TypedHandler::new(Echo);
        let invocation = Invocation {
            input: json!({"count": 21}),
            ..Invocation::default()
        };

        let output = handler.invoke(invocation).await.expect("typed call");

        assert_eq!(output.output, json!(42));
    }

    #[tokio::test]
    async fn typed_handler_reports_the_input_json_path_without_echoing_values() {
        let handler = TypedHandler::new(Echo);
        let invocation = Invocation {
            input: json!({"count": "private-value"}),
            ..Invocation::default()
        };

        let error = handler
            .invoke(invocation)
            .await
            .expect_err("invalid typed input");

        assert_eq!(error.code, "FLEKTOR.OPERATOR.INVALID_INVOCATION");
        assert_eq!(error.details.get("path"), Some(&json!("count")));
        assert!(!error.message.contains("private-value"));
    }

    #[tokio::test]
    async fn typed_handler_returns_a_stable_error_for_unserializable_output() {
        let handler = TypedHandler::new(FailingSerializationOperator);

        let error = handler
            .invoke(Invocation::default())
            .await
            .expect_err("non-finite JSON number");

        assert_eq!(error.code, OPERATOR_OUTPUT_SERIALIZATION_ERROR);
    }

    #[test]
    fn only_an_operation_idempotent_by_key_says_where_its_key_goes() {
        // Arrange
        let operation = || {
            OperatorRegistration::from_fn(
                "APP.EXAMPLE:ECHO",
                |input: Value, _: Invocation| async move { Ok::<_, OperatorError>(input) },
            )
        };

        // Act
        let keyed = operation().with_effect(EffectClass::IdempotentByKey);
        let pure = operation().with_effect(EffectClass::Pure);

        // Assert
        let keyed = keyed.descriptor.effect.expect("declared effect");
        let pure = pure.descriptor.effect.expect("declared effect");
        assert_eq!(
            keyed.key_placement.as_deref(),
            Some("invocation.idempotency_key")
        );
        assert_eq!(pure.key_placement, None);
    }
}

#[cfg(all(test, feature = "json-schema-derive"))]
mod schema_tests {
    use super::{TypedOperator, validate_generated_schema};
    use crate::api::json_schema::SchemaIssue;
    use crate::api::neutral::{Invocation, OperatorDescriptor, OperatorError};
    use serde::Deserialize;
    use serde::Serialize;
    use serde_json::json;

    #[derive(Deserialize, schemars::JsonSchema)]
    #[serde(rename_all = "camelCase")]
    struct Input {
        request: RequestInput,
    }

    #[derive(Deserialize, schemars::JsonSchema)]
    #[serde(rename_all = "camelCase")]
    struct RequestInput {
        request_id: String,
    }

    #[derive(Serialize, schemars::JsonSchema)]
    struct Output {
        accepted: bool,
    }

    struct Echo;

    impl TypedOperator for Echo {
        type Input = Input;
        type Output = Output;

        async fn call(
            &self,
            input: Self::Input,
            _invocation: &Invocation,
        ) -> Result<Self::Output, OperatorError> {
            Ok(Output {
                accepted: !input.request.request_id.is_empty(),
            })
        }
    }

    #[test]
    fn typed_descriptor_derives_and_profile_checks_both_schemas() {
        let descriptor = OperatorDescriptor::typed::<Echo>("FLEKTOR.EXAMPLE:ECHO")
            .expect("supported typed schemas");

        assert_eq!(descriptor.schema_version, 1);
        assert!(descriptor.config_schema["$defs"].is_object());
        assert_eq!(
            descriptor.config_schema["properties"]["request"]["$ref"],
            "#/$defs/RequestInput"
        );
        assert_eq!(
            descriptor.output_schema["properties"]["accepted"]["type"],
            "boolean"
        );
    }

    #[test]
    fn typed_schema_conversion_rejects_keywords_outside_the_profile() {
        let issues = validate_generated_schema(json!({
            "type": "object",
            "properties": {"value": {"type": "string", "readOnly": true}}
        }))
        .expect_err("unsupported schema keyword");

        assert!(issues.iter().any(|issue: &SchemaIssue| {
            issue.code == "unsupported_schema_keyword" && issue.pointer.contains("readOnly")
        }));
    }

    #[test]
    fn typed_schema_conversion_removes_non_contract_documentation_annotations() {
        let schema = validate_generated_schema(json!({
            "title": "Input",
            "type": "object",
            "properties": {"value": {"description": "A value", "type": "string"}}
        }))
        .expect("profile schema");

        assert!(schema.get("title").is_none());
        assert!(schema["properties"]["value"].get("description").is_none());
    }
}
