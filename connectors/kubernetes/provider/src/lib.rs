#![allow(unexpected_cfgs)]
#![cfg(feature = "kubernetes")]

use std::mem::take as MemTake;
extern crate self as provider_kubernetes;

use std::sync::Arc;

mod client;
mod profile;
mod runner;

use async_trait::async_trait;
use flektor_kubernetes::{CAPABILITY, KIND, KubernetesConfig, OWNER, descriptor};
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, Invocation,
    InvocationReservation, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    SecretHandleResolver, StaticConnectorPackage,
};
use serde_json::{Value, json};

use self::profile::KubernetesProviderProfile;

struct KubernetesHandler {
    profile: Option<Arc<KubernetesProviderProfile>>,
}

#[async_trait]
impl OperatorHandler for KubernetesHandler {
    async fn invoke(&self, mut invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let config: KubernetesConfig = serde_json::from_value(MemTake(&mut invocation.input))
            .map_err(|_error| {
                OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
            })?;
        config.validate()?;
        if let Some(profile) = &self.profile {
            let output = runner::KubernetesRunner::run(&invocation, &config, profile).await?;
            invocation.services.check_cancelled()?;
            return Ok(OperatorOutput {
                output: serde_json::to_value(output).map_err(|_| {
                    OperatorError::new("INTERNAL", "Kubernetes output could not be serialized")
                })?,
                metadata: [("connector".into(), Value::String(OWNER.into()))]
                    .into_iter()
                    .collect(),
                ..Default::default()
            });
        }
        let mut input = serde_json::to_value(&config)
            .map_err(|_| {
                OperatorError::new("INTERNAL", "Kubernetes input could not be serialized")
            })?
            .as_object()
            .cloned()
            .ok_or_else(|| OperatorError::new("INTERNAL", "Kubernetes input is not an object"))?;
        if let Some(reference) = config.kubeconfig.as_deref() {
            let scoped_secrets = invocation.organization_scoped_secrets()?;
            let value = resolve_secret(reference, &scoped_secrets)?;
            input.insert("kubeconfig".into(), Value::String(value));
        }
        let result = invocation
            .services
            .capabilities
            .invoke_required(
                &CapabilityRequirement::standard(CAPABILITY)?,
                Value::Object(input),
            )
            .await?;
        invocation.services.check_cancelled()?;
        Ok(OperatorOutput {
            output: normalize_output(&result, config.max_log_bytes)?,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

fn resolve_secret(
    reference: &str,
    secrets: &dyn SecretHandleResolver,
) -> Result<String, OperatorError> {
    let handle = reference
        .strip_prefix("@secret.")
        .filter(|handle| !handle.is_empty())
        .ok_or_else(|| OperatorError::invalid(format!("{KIND} secret reference is invalid")))?;
    let value = secrets.resolve(handle)?;
    String::from_utf8(value)
        .map_err(|_| OperatorError::new("FLEKTOR.KUBERNETES.SECRET_INVALID", "secret is not UTF-8"))
}

fn normalize_output(value: &Value, maximum: usize) -> Result<Value, OperatorError> {
    let object = value.as_object().ok_or_else(|| {
        OperatorError::new(
            "FLEKTOR.KUBERNETES.RESPONSE_INVALID",
            "Kubernetes response is not an object",
        )
    })?;
    let log_tail = object
        .get("logTail")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let bytes = log_tail.as_bytes();
    let truncated = bytes.len() > maximum;
    let log_tail = String::from_utf8_lossy(&bytes[..bytes.len().min(maximum)]).into_owned();
    let artifact_references = object
        .get("artifactReferences")
        .cloned()
        .unwrap_or_else(|| Value::Array(Vec::new()));
    Ok(json!({
        "exitCode": object.get("exitCode").cloned().unwrap_or(Value::Null),
        "logTail": log_tail,
        "logTruncated": truncated,
        "artifactReferences": artifact_references
    }))
}

fn validate_config(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<KubernetesConfig>(Value::Object(input.clone()))
        .map_err(|_error| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        })
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

pub struct KubernetesProvider;

impl KubernetesProvider {
    pub fn registration() -> OperatorRegistration {
        Self::registration_with_profile(None)
    }

    pub fn configured_package(profile: Value) -> Result<StaticConnectorPackage, OperatorError> {
        let profile = KubernetesProviderProfile::parse(profile)?;
        Ok(Self::package_with_profile(Some(Arc::new(profile))))
    }

    fn registration_with_profile(
        profile: Option<Arc<KubernetesProviderProfile>>,
    ) -> OperatorRegistration {
        let mut descriptor = descriptor();
        if profile.is_some() {
            descriptor
                .capabilities
                .retain(|capability| capability != CAPABILITY);
            descriptor.capability_requirements.clear();
            descriptor
                .required_ports
                .retain(|port| port != "kubernetes");
            descriptor
                .required_ports
                .extend(["external_execution_reservation".into(), "secrets".into()]);
            descriptor
                .required_ports
                .push("external_execution_journal".into());
            descriptor.output_schema = Self::configured_output_schema();
            descriptor.description =
                "Runs digest-pinned Kubernetes Jobs through the Host Kubernetes API provider."
                    .into();
            descriptor.error_codes.extend([
                "EXTERNAL_AUTH_FAILED".into(),
                "EXTERNAL_CANCELLED".into(),
                "EXTERNAL_JOURNAL_UNAVAILABLE".into(),
                "EXTERNAL_LIMIT_EXCEEDED".into(),
                "EXTERNAL_OUTCOME_UNCERTAIN".into(),
                "EXTERNAL_POLICY_DENIED".into(),
                "EXTERNAL_REMOTE_FAILED".into(),
                "EXTERNAL_RESERVATION_UNAVAILABLE".into(),
                "EXTERNAL_SPAWN_FAILED".into(),
                "EXTERNAL_TIMEOUT".into(),
            ]);
        }
        OperatorRegistration::new(descriptor, Arc::new(KubernetesHandler { profile }))
            .with_validator(Arc::new(validate_config))
    }

    fn configured_output_schema() -> serde_json::Map<String, Value> {
        json!({
            "type": "object",
            "required": ["success", "exitCode", "stdout", "stderr", "stdoutTruncated", "stderrTruncated", "logsSuppressed"],
            "properties": {
                "success": {"type": "boolean"},
                "exitCode": {"type": "integer"},
                "stdout": {"type": "string"},
                "stderr": {"type": "string"},
                "stdoutTruncated": {"type": "boolean"},
                "stderrTruncated": {"type": "boolean"},
                "logsSuppressed": {"type": "boolean"}
            }
        })
        .as_object()
        .cloned()
        .unwrap_or_default()
    }

    pub fn package() -> StaticConnectorPackage {
        Self::package_with_profile(None)
    }

    fn package_with_profile(
        profile: Option<Arc<KubernetesProviderProfile>>,
    ) -> StaticConnectorPackage {
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.kubernetes", env!("CARGO_PKG_VERSION"));
        manifest
            .capabilities
            .extend(["kubernetes".into(), CAPABILITY.into(), "bounded".into()]);
        if profile.is_some() {
            manifest
                .capabilities
                .retain(|capability| capability != CAPABILITY);
        }
        manifest.permissions.insert("network.egress".into());
        manifest.required_services.push("secrets".into());
        if profile.is_none() {
            manifest.required_services.push("kubernetes".into());
        } else {
            manifest.required_services.extend([
                "external_execution_reservation".into(),
                "external_execution_journal".into(),
            ]);
        }
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest,
            vec![Self::registration_with_profile(profile)],
            Arc::new(validate_config),
        )
    }

    async fn finalize_reservation(
        reservation: Box<dyn InvocationReservation>,
        result: &Result<runner::KubernetesOutput, OperatorError>,
    ) -> Result<(), OperatorError> {
        if result
            .as_ref()
            .is_err_and(|error| error.code == "EXTERNAL_OUTCOME_UNCERTAIN")
        {
            reservation.retain_on_uncertain().await
        } else {
            reservation.release().await
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::provider_kubernetes::{
        CAPABILITY, KubernetesProvider, normalize_output, resolve_secret, validate_config,
    };
    use flektor_plugin_sdk::{ConnectorPackage, OperatorError, SecretHandleResolver};
    use serde_json::json;

    struct TestSecrets;

    impl SecretHandleResolver for TestSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            match handle {
                "KUBECONFIG" => Ok(b"fixture-kubeconfig".to_vec()),
                "INVALID_UTF8" => Ok(vec![0xff]),
                _ => Err(OperatorError::new("TEST.SECRET_MISSING", "missing secret")),
            }
        }
    }

    #[test]
    fn package_preserves_kubernetes_operator() {
        // Arrange
        let package = KubernetesProvider::package();

        // Act
        let validation = package.validate();

        // Assert
        assert!(validation.is_ok());
        assert_eq!(
            package.operators()[0].descriptor.kind,
            "FLEKTOR.KUBERNETES:RUN"
        );
    }

    #[test]
    fn configured_package_replaces_capability_with_external_provider_contract() {
        // Arrange
        let settings = json!({
            "allowedApiServers": ["https://kube.example:6443"],
            "allowedNamespaces": {"jobs": ["flektor-worker"]},
            "kubeconfigSecretHandles": ["KUBECONFIG"],
            "maxCpuMillicores": 1000,
            "maxMemoryBytes": 536870912
        });

        // Act
        let package = KubernetesProvider::configured_package(settings).expect("profile accepted");
        let descriptor = &package.operators()[0].descriptor;

        // Assert
        assert!(!descriptor.capabilities.contains(&CAPABILITY.into()));
        assert!(!descriptor.required_ports.contains(&"kubernetes".into()));
        assert!(
            descriptor.output_schema["properties"]
                .get("stdout")
                .is_some()
        );
        assert!(
            descriptor
                .required_ports
                .contains(&"external_execution_reservation".into())
        );
        assert!(
            descriptor
                .required_ports
                .contains(&"external_execution_journal".into())
        );
    }

    #[test]
    fn registration_preserves_the_capability_forwarding_path() {
        // Arrange
        let registration = KubernetesProvider::registration();

        // Act
        let descriptor = registration.descriptor;

        // Assert
        assert!(descriptor.capabilities.contains(&CAPABILITY.into()));
        assert!(descriptor.required_ports.contains(&"kubernetes".into()));
    }

    #[test]
    fn default_capability_output_is_bounded_and_fills_optional_fields() {
        // Arrange
        let response = json!({"logTail": "abcdef"});

        // Act
        let output = normalize_output(&response, 3).expect("object response");

        // Assert
        assert_eq!(output["exitCode"], serde_json::Value::Null);
        assert_eq!(output["logTail"], "abc");
        assert_eq!(output["logTruncated"], true);
        assert_eq!(output["artifactReferences"], json!([]));
    }

    #[test]
    fn default_capability_output_rejects_non_object_responses() {
        // Arrange
        let response = json!("invalid");

        // Act
        let result = normalize_output(&response, 16);

        // Assert
        assert_eq!(
            result.expect_err("response must be an object").code,
            "FLEKTOR.KUBERNETES.RESPONSE_INVALID"
        );
    }

    #[test]
    fn capability_secret_resolution_validates_handle_and_utf8() {
        // Arrange
        let secrets = TestSecrets;

        // Act
        let resolved = resolve_secret("@secret.KUBECONFIG", &secrets);
        let invalid_reference = resolve_secret("KUBECONFIG", &secrets);
        let invalid_utf8 = resolve_secret("@secret.INVALID_UTF8", &secrets);

        // Assert
        assert_eq!(resolved.expect("valid secret handle"), "fixture-kubeconfig");
        assert!(invalid_reference.is_err());
        assert_eq!(
            invalid_utf8.expect_err("secret must be UTF-8").code,
            "FLEKTOR.KUBERNETES.SECRET_INVALID"
        );
    }

    #[test]
    fn capability_config_validation_accepts_valid_input_and_rejects_missing_fields() {
        // Arrange
        let valid = json!({
            "image": "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "namespace": "jobs",
            "jobName": "nightly",
            "serviceAccountName": "flektor-worker"
        })
        .as_object()
        .cloned()
        .expect("object config");
        let invalid = json!({}).as_object().cloned().expect("object config");

        // Act
        let accepted = validate_config(&valid);
        let rejected = validate_config(&invalid);

        // Assert
        assert!(accepted.is_ok());
        assert!(rejected.is_err());
    }

    #[test]
    fn capability_config_validation_rejects_arbitrary_manifest_fields() {
        // Arrange
        let config = json!({
            "image": "registry.example/job@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "namespace": "jobs",
            "jobName": "nightly",
            "serviceAccountName": "flektor-worker",
            "manifest": {"kind": "Pod"}
        })
        .as_object()
        .cloned()
        .expect("object config");

        // Act
        let result = validate_config(&config);

        // Assert
        assert!(result.is_err());
    }
}
