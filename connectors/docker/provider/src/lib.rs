#![allow(unexpected_cfgs)]

extern crate self as provider_docker;

#[cfg(unix)]
mod engine;
mod profile;
#[cfg(unix)]
mod runner;
#[cfg(unix)]
mod secrets;

use std::mem::take;
use std::sync::Arc;

#[cfg(unix)]
use crate::provider_docker::runner::DockerRunner;
use async_trait::async_trait;
#[cfg(unix)]
use flektor_docker::DockerOutput;
use flektor_docker::{CAPABILITY, DockerConfig, KIND, OWNER, descriptor};
#[cfg(unix)]
use flektor_plugin_sdk::InvocationReservation;
use flektor_plugin_sdk::{
    CapabilityRequirement, ConnectorError, ConnectorPackageManifest, Invocation, OperatorError,
    OperatorHandler, OperatorOutput, OperatorRegistration, StaticConnectorPackage,
};
use profile::DockerProviderProfile;
use serde_json::Value;

struct DockerHandler {
    profile: Option<Arc<DockerProviderProfile>>,
}

#[async_trait]
impl OperatorHandler for DockerHandler {
    async fn invoke(&self, mut invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let config: DockerConfig =
            serde_json::from_value(take(&mut invocation.input)).map_err(|_| {
                OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
            })?;
        config.validate()?;
        if let Some(profile) = &self.profile {
            #[cfg(unix)]
            {
                let output = DockerRunner::run(&invocation, &config, profile).await?;
                invocation.services.check_cancelled()?;
                return Ok(OperatorOutput {
                    output: serde_json::to_value(output).map_err(|_| {
                        OperatorError::new("INTERNAL", "Docker output could not be serialized")
                    })?,
                    metadata: [("connector".into(), Value::String(OWNER.into()))]
                        .into_iter()
                        .collect(),
                    ..Default::default()
                });
            }
            #[cfg(not(unix))]
            {
                let _ = profile;
                return Err(OperatorError::new(
                    "EXTERNAL_CAPABILITY_UNAVAILABLE",
                    "Docker Engine API over Unix sockets is unsupported on this platform",
                ));
            }
        }
        let output = invocation
            .services
            .capabilities
            .invoke_required(
                &CapabilityRequirement::standard(CAPABILITY)?,
                serde_json::to_value(config).map_err(|_| {
                    OperatorError::new(
                        "FLEKTOR.DOCKER.INVALID_INPUT",
                        "docker input is not serializable",
                    )
                })?,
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

impl DockerHandler {
    #[cfg(unix)]
    async fn finalize_reservation(
        reservation: Box<dyn InvocationReservation>,
        result: &Result<DockerOutput, OperatorError>,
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

fn validate_config(input: &serde_json::Map<String, Value>) -> Result<(), ConnectorError> {
    serde_json::from_value::<DockerConfig>(Value::Object(input.clone()))
        .map_err(|_| {
            ConnectorError::InvalidOperator(format!("{KIND} config: {error}", error = "<redacted>"))
        })
        .and_then(|config| {
            config
                .validate()
                .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))
        })
}

pub struct DockerProvider;

impl DockerProvider {
    pub fn registration() -> OperatorRegistration {
        Self::registration_with_profile(None)
    }

    pub fn package() -> StaticConnectorPackage {
        Self::package_with_profile(None)
    }

    pub fn configured_package(profile: Value) -> Result<StaticConnectorPackage, OperatorError> {
        let profile = DockerProviderProfile::parse(profile)?;
        Ok(Self::package_with_profile(Some(Arc::new(profile))))
    }

    fn registration_with_profile(
        profile: Option<Arc<DockerProviderProfile>>,
    ) -> OperatorRegistration {
        let mut descriptor = descriptor();
        if profile.is_some() {
            descriptor
                .capabilities
                .retain(|capability| capability != CAPABILITY);
            descriptor.capability_requirements.clear();
            descriptor.required_ports.extend([
                "external_execution_reservation".into(),
                "external_execution_journal".into(),
            ]);
            descriptor.description =
                "Runs an allowlisted Host Docker daemon with a bounded container profile.".into();
            descriptor.error_codes.extend([
                "EXTERNAL_AUTH_FAILED".into(),
                "EXTERNAL_CANCELLED".into(),
                "EXTERNAL_CAPABILITY_UNAVAILABLE".into(),
                "EXTERNAL_JOURNAL_UNAVAILABLE".into(),
                "EXTERNAL_LIMIT_EXCEEDED".into(),
                "EXTERNAL_OUTCOME_UNCERTAIN".into(),
                "EXTERNAL_POLICY_DENIED".into(),
                "EXTERNAL_REMOTE_FAILED".into(),
                "EXTERNAL_RESERVATION_UNAVAILABLE".into(),
                "EXTERNAL_TIMEOUT".into(),
            ]);
        }
        OperatorRegistration::new(descriptor, Arc::new(DockerHandler { profile }))
            .with_validator(Arc::new(validate_config))
    }

    fn package_with_profile(profile: Option<Arc<DockerProviderProfile>>) -> StaticConnectorPackage {
        let mut manifest =
            ConnectorPackageManifest::new(OWNER, "flektor.docker", env!("CARGO_PKG_VERSION"));
        manifest
            .capabilities
            .extend(["process".into(), "container".into(), "bounded".into()]);
        manifest.permissions.insert("process.execute".into());
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest,
            vec![Self::registration_with_profile(profile)],
            Arc::new(validate_config),
        )
    }
}

#[cfg(test)]
mod tests {
    use flektor_plugin_sdk::ConnectorPackage;
    #[cfg(unix)]
    use std::os::unix::net::UnixListener as OsUnixNetUnixListener;

    use super::DockerProvider;

    #[test]
    fn package_preserves_docker_operator() {
        // Arrange
        let package = DockerProvider::package();

        // Act
        let validation = package.validate();

        // Assert
        assert_eq!(package.operators()[0].descriptor.kind, "FLEKTOR.DOCKER:RUN");
        assert!(validation.is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn configured_package_uses_host_reservation_instead_of_capability_forwarding() {
        // Arrange
        let directory = tempfile::tempdir().expect("profile fixture directory");
        let socket_path = directory.path().join("docker.sock");
        let _socket = OsUnixNetUnixListener::bind(&socket_path).expect("profile fixture socket");
        let profile = serde_json::json!({
            "allowedDaemonSockets": [socket_path],
            "maxMemoryBytes": 1048576,
            "maxCpuNanoCpus": 1000000000,
            "maxPids": 64,
            "maxWritableBytes": 1048576
        });

        // Act
        let package = DockerProvider::configured_package(profile).expect("configured package");
        let descriptor = &package.operators()[0].descriptor;

        // Assert
        assert!(
            !descriptor
                .capabilities
                .contains(&"flektor.docker.run.v1".into())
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
}
