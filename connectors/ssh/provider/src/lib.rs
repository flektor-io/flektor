#![allow(unexpected_cfgs)]
#![cfg(feature = "ssh")]

extern crate self as provider_ssh;

#[cfg(not(target_arch = "wasm32"))]
mod client;
#[cfg(not(target_arch = "wasm32"))]
mod profile;
#[cfg(not(target_arch = "wasm32"))]
mod remote_path;
#[cfg(not(target_arch = "wasm32"))]
mod runner;

use std::sync::Arc;

use async_trait::async_trait;
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, Invocation, OperatorError,
    OperatorHandler, OperatorOutput, OperatorRegistration, SecretHandleResolver,
    StaticConnectorPackage,
};
use flektor_ssh::{
    EXEC_CAPABILITY, OWNER, Operation, RUN_KIND, SFTP_KIND, SshConfig, TRANSFER_CAPABILITY,
    run_descriptor, sftp_descriptor,
};
#[cfg(not(target_arch = "wasm32"))]
use profile::SshProviderProfile;
#[cfg(not(target_arch = "wasm32"))]
use runner::SshRunner;
use serde_json::{Map, Value};

struct SshHandler {
    operation: Operation,
    #[cfg(not(target_arch = "wasm32"))]
    profile: Option<Arc<SshProviderProfile>>,
}

#[async_trait]
impl OperatorHandler for SshHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let mut input = invocation
            .input
            .as_object()
            .cloned()
            .ok_or_else(|| OperatorError::invalid("SSH input must be an object"))?;
        let config: SshConfig =
            serde_json::from_value(Value::Object(input.clone())).map_err(|_| {
                OperatorError::invalid(format!(
                    "{} config: {error}",
                    kind(self.operation),
                    error = "<redacted>"
                ))
            })?;
        config.validate(self.operation)?;
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(profile) = &self.profile {
            let output = SshRunner::run(&invocation, &config, profile, self.operation).await?;
            invocation.services.check_cancelled()?;
            return Ok(OperatorOutput {
                output,
                metadata: [("connector".into(), Value::String(OWNER.into()))]
                    .into_iter()
                    .collect(),
                ..Default::default()
            });
        }
        let scoped_secrets = invocation.organization_scoped_secrets()?;
        resolve_credentials(&mut input, &config, &scoped_secrets, self.operation)?;
        let capability = match self.operation {
            Operation::Run => EXEC_CAPABILITY,
            Operation::Sftp => TRANSFER_CAPABILITY,
        };
        let output = invocation
            .services
            .capabilities
            .invoke_required(
                &CapabilityRequirement::standard(capability)?,
                Value::Object(input),
            )
            .await?;
        invocation.services.check_cancelled()?;
        Ok(OperatorOutput {
            output,
            metadata: [("connector".into(), Value::String(OWNER.into()))]
                .into_iter()
                .collect(),
            ..Default::default()
        })
    }
}

fn kind(operation: Operation) -> &'static str {
    match operation {
        Operation::Run => RUN_KIND,
        Operation::Sftp => SFTP_KIND,
    }
}

fn resolve_credentials(
    input: &mut Map<String, Value>,
    config: &SshConfig,
    secrets: &dyn SecretHandleResolver,
    operation: Operation,
) -> Result<(), OperatorError> {
    for (field, reference) in [
        ("privateKey", config.private_key.as_deref()),
        ("password", config.password.as_deref()),
    ] {
        if let Some(reference) = reference {
            input.insert(
                field.into(),
                Value::String(resolve_secret(reference, secrets, operation)?),
            );
        }
    }
    Ok(())
}

fn resolve_secret(
    reference: &str,
    secrets: &dyn SecretHandleResolver,
    operation: Operation,
) -> Result<String, OperatorError> {
    let handle = reference
        .strip_prefix("@secret.")
        .filter(|handle| !handle.is_empty())
        .ok_or_else(|| {
            OperatorError::invalid(format!("{} secret reference is invalid", kind(operation)))
        })?;
    let value = secrets.resolve(handle)?;
    String::from_utf8(value)
        .map_err(|_| OperatorError::new("FLEKTOR.SSH.SECRET_INVALID", "secret is not UTF-8"))
}

fn validate_config(
    config: &serde_json::Map<String, Value>,
    operation: Operation,
) -> Result<(), ConnectorError> {
    let config: SshConfig =
        serde_json::from_value(Value::Object(config.clone())).map_err(|_| {
            ConnectorError::InvalidOperator(format!(
                "{} config: {error}",
                kind(operation),
                error = "<redacted>"
            ))
        })?;
    config
        .validate(operation)
        .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
}

fn validate_run_config(config: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    validate_config(config, Operation::Run)
}

fn validate_sftp_config(config: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    validate_config(config, Operation::Sftp)
}

pub struct SshProvider;

impl SshProvider {
    pub fn registration() -> Vec<OperatorRegistration> {
        #[cfg(not(target_arch = "wasm32"))]
        return Self::registration_with_profile(None);
        #[cfg(target_arch = "wasm32")]
        vec![
            OperatorRegistration::new(
                run_descriptor(),
                Arc::new(SshHandler {
                    operation: Operation::Run,
                }),
            )
            .with_validator(Arc::new(validate_run_config)),
            OperatorRegistration::new(
                sftp_descriptor(),
                Arc::new(SshHandler {
                    operation: Operation::Sftp,
                }),
            )
            .with_validator(Arc::new(validate_sftp_config)),
        ]
    }

    pub fn package() -> StaticConnectorPackage {
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.ssh", env!("CARGO_PKG_VERSION"));
        manifest.capabilities.extend([
            "ssh".into(),
            EXEC_CAPABILITY.into(),
            TRANSFER_CAPABILITY.into(),
            "host-key-verification".into(),
        ]);
        manifest.permissions.insert("network.egress".into());
        manifest
            .required_services
            .extend(["ssh".into(), "secrets".into()]);
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest,
            Self::registration(),
            Arc::new(|_| Ok(())),
        )
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn configured_package(profile: Value) -> Result<StaticConnectorPackage, OperatorError> {
        let profile = Arc::new(SshProviderProfile::parse(profile)?);
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.ssh", env!("CARGO_PKG_VERSION"));
        manifest
            .capabilities
            .extend(["ssh".into(), "host-key-verification".into()]);
        manifest.permissions.insert("network.egress".into());
        manifest
            .required_services
            .extend(["ssh".into(), "secrets".into()]);
        Ok(StaticConnectorPackage::from_registrations_with_manifest(
            manifest,
            Self::registration_with_profile(Some(profile)),
            Arc::new(|_| Ok(())),
        ))
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn registration_with_profile(
        profile: Option<Arc<SshProviderProfile>>,
    ) -> Vec<OperatorRegistration> {
        let mut run_descriptor = run_descriptor();
        let mut sftp_descriptor = sftp_descriptor();
        if profile.is_some() {
            for descriptor in [&mut run_descriptor, &mut sftp_descriptor] {
                descriptor.capabilities.clear();
                descriptor.capability_requirements.clear();
                descriptor.required_ports.extend([
                    "external_execution_reservation".into(),
                    "external_execution_journal".into(),
                ]);
                descriptor.error_codes.extend([
                    "EXTERNAL_ALGORITHM_UNAVAILABLE".into(),
                    "EXTERNAL_AUTH_FAILED".into(),
                    "EXTERNAL_CANCELLED".into(),
                    "EXTERNAL_CONNECT_FAILED".into(),
                    "EXTERNAL_HOST_KEY_MISMATCH".into(),
                    "EXTERNAL_JOURNAL_UNAVAILABLE".into(),
                    "EXTERNAL_LIMIT_EXCEEDED".into(),
                    "EXTERNAL_OUTCOME_UNCERTAIN".into(),
                    "EXTERNAL_POLICY_DENIED".into(),
                    "EXTERNAL_REMOTE_FAILED".into(),
                    "EXTERNAL_RESERVATION_UNAVAILABLE".into(),
                    "EXTERNAL_TIMEOUT".into(),
                ]);
            }
        }
        vec![
            OperatorRegistration::new(
                run_descriptor,
                Arc::new(SshHandler {
                    operation: Operation::Run,
                    profile: profile.clone(),
                }),
            )
            .with_validator(Arc::new(validate_run_config)),
            OperatorRegistration::new(
                sftp_descriptor,
                Arc::new(SshHandler {
                    operation: Operation::Sftp,
                    profile,
                }),
            )
            .with_validator(Arc::new(validate_sftp_config)),
        ]
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CAPABILITY_PROVIDER_FAILED, CapabilityInvoker, ConnectorPackage, ConnectorServices,
        Invocation, OperatorError,
    };
    use serde_json::{Value, json};

    use crate::provider_ssh::{EXEC_CAPABILITY, RUN_KIND, SshProvider};

    #[test]
    fn package_preserves_run_and_sftp_operators() {
        // Arrange
        let package = SshProvider::package();

        // Act
        let run = package
            .operators()
            .iter()
            .find(|operator| operator.descriptor.kind == RUN_KIND)
            .expect("SSH run operator");

        // Assert
        assert!(package.validate().is_ok());
        assert_eq!(package.operators().len(), 2);
        assert!(
            run.descriptor
                .capabilities
                .contains(&EXEC_CAPABILITY.into())
        );
    }

    struct SentinelCapability;

    #[async_trait]
    impl CapabilityInvoker for SentinelCapability {
        async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
            Err(OperatorError::capability_provider_failed(
                "SENTINEL_SSH_PROVIDER_RESPONSE",
            ))
        }
    }

    #[tokio::test]
    async fn forwarded_provider_diagnostics_redact_display_debug_and_log_output() {
        // Arrange
        let registration = SshProvider::registration()
            .into_iter()
            .next()
            .expect("SSH run registration");
        let invocation = Invocation {
            input: json!({
                "host": "server.example",
                "username": "runner",
                "knownHosts": "server.example ssh-ed25519 AAAA",
                "hostKey": "SHA256:fingerprint",
                "argv": ["uname", "-a"]
            }),
            metadata: [("organizationId".into(), json!("org"))]
                .into_iter()
                .collect(),
            services: ConnectorServices {
                capabilities: Arc::new(SentinelCapability),
                ..Default::default()
            },
            ..Default::default()
        };

        // Act
        let error = registration
            .handler
            .invoke(invocation)
            .await
            .expect_err("sentinel provider failure");
        let display = error.to_string();
        let debug = format!("{error:?}");
        let captured_log = format!("SSH provider failed: {error:?}");

        // Assert
        assert_eq!(error.code, CAPABILITY_PROVIDER_FAILED);
        assert!(!display.contains("SENTINEL_SSH_PROVIDER_RESPONSE"));
        assert!(!debug.contains("SENTINEL_SSH_PROVIDER_RESPONSE"));
        assert!(!captured_log.contains("SENTINEL_SSH_PROVIDER_RESPONSE"));
    }
}
