use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, EffectClass,
    EffectDeclaration, OperatorDescriptor,
};
use serde_json::{Value, json};

use super::config::PythonConfig;

pub const KIND: &str = "FLEKTOR.PYTHON:RUN";
pub const OWNER: &str = "flektor-python";
pub const CAPABILITY: &str = "flektor.python.run.v1";

pub struct PythonConnector;

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned Python capability."
)]
pub fn capability_requirement() -> CapabilityRequirement {
    CapabilityRequirement::standard(CAPABILITY).expect("versioned Python capability")
}

pub fn descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        kind: KIND.into(),
        schema_version: 2,
        label: "Python rules".into(),
        description: "Executes Python-compatible code through the neutral WASM capability boundary.".into(),
        category: "integrations".into(),
        icon: "code".into(),
        config_schema: json!({"type":"object", "required":["functionId"], "properties":{"functionId":{"type":"string"},"resource":{"type":"string"},"context":{"type":"object"},"nodes":{"type":"object"}}}).as_object().cloned().unwrap_or_default(),
        output_schema: json!({"type":"object", "additionalProperties":true}).as_object().cloned().unwrap_or_default(),
        graph_rules: json!({"terminal":false}).as_object().cloned().unwrap_or_default(),
        capabilities: vec![CAPABILITY.into()],
        capability_requirements: vec![capability_requirement()],
        effect: Some(EffectDeclaration {
            class: Some(EffectClass::AtLeastOnce),
            key_placement: Some("host capability invocation context".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub fn validator(config: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    let config = serde_json::from_value::<PythonConfig>(Value::Object(config.clone())).map_err(
        |_error| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        },
    )?;
    config
        .validate()
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

pub fn manifest() -> ConnectorPackageManifest {
    let mut manifest =
        ConnectorPackageManifest::new(OWNER, "flektor.python", env!("CARGO_PKG_VERSION"));
    manifest.permissions.insert("wasm.execute".into());
    manifest
}

#[cfg(test)]
mod tests {
    use super::{KIND, OWNER, descriptor};

    #[test]
    fn definition_preserves_python_identity() {
        assert_eq!(KIND, "FLEKTOR.PYTHON:RUN");
        assert_eq!(OWNER, "flektor-python");
        assert_eq!(descriptor().kind, KIND);
    }
}
