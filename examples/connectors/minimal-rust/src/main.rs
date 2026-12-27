use std::error::Error;
use std::future::Future;
use std::sync::Arc;

use flektor_sdk::plugins::api::{
    ConnectorPackage, EffectClass, EffectDeclaration, Invocation, OperatorDescriptor,
    OperatorError, OperatorRegistration, StaticConnectorPackage,
};
use flektor_sdk::plugins::{TypedHandler, TypedOperator};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Deserialize, JsonSchema)]
struct EchoInput {
    value: String,
}

#[derive(JsonSchema, Serialize)]
struct EchoOutput {
    value: String,
}

struct EchoOperator;

impl TypedOperator for EchoOperator {
    type Input = EchoInput;
    type Output = EchoOutput;

    fn call(
        &self,
        input: Self::Input,
        _invocation: &Invocation,
    ) -> impl Future<Output = Result<Self::Output, OperatorError>> + Send {
        async move { Ok(EchoOutput { value: input.value }) }
    }
}

fn package() -> StaticConnectorPackage {
    let mut descriptor = OperatorDescriptor::typed::<EchoOperator>("FLEKTOR.EXAMPLE:ECHO")
        .expect("Echo input and output schemas use the Flektor profile");
    descriptor.label = "Echo".into();
    descriptor.description = "Returns the supplied value.".into();
    descriptor.category = "utility".into();
    descriptor.icon = "echo".into();
    descriptor.effect = Some(EffectDeclaration::fixed(EffectClass::Pure));
    let registration =
        OperatorRegistration::new(descriptor, Arc::new(TypedHandler::new(EchoOperator)));
    StaticConnectorPackage::from_registrations(
        "flektor-echo",
        "flektor.example",
        "0.1.0",
        vec![registration],
    )
}

fn main() -> Result<(), Box<dyn Error>> {
    package().validate()?;
    Ok(())
}
