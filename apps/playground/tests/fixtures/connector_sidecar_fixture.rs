use std::error::Error as ErrorError;
use std::sync::Arc;

use async_trait::async_trait;
use flektor_host::plugin_host::SidecarLauncher;
use flektor_plugin_sdk::{
    EffectClass, EffectDeclaration, Invocation, OperatorDescriptor, OperatorError, OperatorHandler,
    OperatorOutput, OperatorRegistration, StaticConnectorPackage,
};

struct EchoOperator;

#[async_trait]
impl OperatorHandler for EchoOperator {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        Ok(OperatorOutput {
            output: invocation.input,
            ..OperatorOutput::default()
        })
    }
}

fn package() -> Result<StaticConnectorPackage, serde_json::Error> {
    let descriptor = OperatorDescriptor {
        kind: "TEST.ACTIVATION:ECHO".into(),
        schema_version: 1,
        config_schema: serde_json::from_value(serde_json::json!({"type":"object"}))?,
        output_schema: serde_json::from_value(serde_json::json!({"type":"object"}))?,
        error_codes: vec!["TEST.ACTIVATION.RETRY".into()],
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..OperatorDescriptor::default()
    };
    Ok(StaticConnectorPackage::from_registrations(
        "test.activation.sidecar",
        "test.activation",
        "1.0.0",
        vec![OperatorRegistration::new(
            descriptor,
            Arc::new(EchoOperator),
        )],
    ))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn ErrorError>> {
    SidecarLauncher::run_package_sidecar(package()?).await?;
    Ok(())
}
