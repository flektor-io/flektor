use std::collections::BTreeSet;
use std::env::var;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::plugin_host::SidecarLaunchError;
use crate::plugin_host::server::SidecarLauncher;
use crate::plugin_runtime::{InvocationRunner, WasmRunner};
use flektor_plugin_sdk::{
    BackendDescriptor, ConnectorOperatorDefinition, ConnectorPackage, ConnectorPackageManifest,
    DescriptorDigest, ExecutionMode, OperatorDescriptor,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::{
    CapabilityBindings, CapabilityPolicy, ComponentExecutor, ComponentHost, HTTP_CAPABILITY_ID,
    SECRETS, WIT_PACKAGE, WIT_VERSION, WasmComponentLimits, WasmComponentManifest,
    canonical_capability,
};

const RUNNER_METADATA_ENV: &str = "FLEKTOR_WASM_RUNNER_METADATA";
const MAX_RUNNER_METADATA_BYTES: usize = 1024 * 1024;
const SUPPORTED_CAPABILITIES: [&str; 2] = [HTTP_CAPABILITY_ID, SECRETS];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WasmRunnerMetadata {
    package_id: String,
    package_version: String,
    component_path: PathBuf,
    component_sha256: String,
    descriptor_sha256: String,
    descriptors: Vec<OperatorDescriptor>,
    capabilities: BTreeSet<String>,
    permissions: BTreeSet<String>,
    #[serde(default)]
    limits: WasmComponentLimits,
}

impl WasmRunnerMetadata {
    #[expect(
        clippy::disallowed_methods,
        reason = "A plugin sidecar process is a composition root and receives its launch contract through the environment."
    )]
    fn from_environment() -> Result<Self, SidecarLaunchError> {
        let encoded = var(RUNNER_METADATA_ENV).map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration("runner metadata is unavailable".into())
        })?;
        if encoded.len() > MAX_RUNNER_METADATA_BYTES {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "runner metadata exceeds its configured limit".into(),
            ));
        }
        serde_json::from_str(&encoded).map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration("runner metadata is invalid".into())
        })
    }

    fn validate(&self) -> Result<(), SidecarLaunchError> {
        if self.package_id.trim().is_empty()
            || self.package_version.trim().is_empty()
            || self.component_path.as_os_str().is_empty()
            || self.descriptors.is_empty()
            || self.component_sha256.trim().is_empty()
            || self.descriptor_sha256.trim().is_empty()
        {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "runner metadata is incomplete".into(),
            ));
        }
        let supported = SUPPORTED_CAPABILITIES.into_iter().collect::<BTreeSet<_>>();
        if self
            .capabilities
            .iter()
            .any(|capability| !supported.contains(canonical_capability(capability).as_str()))
        {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "component requests a capability that the Wasm runner cannot mediate".into(),
            ));
        }
        if self
            .descriptors
            .iter()
            .any(|descriptor| descriptor.kind.trim() != descriptor.kind.to_ascii_uppercase())
        {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "component descriptors are not normalized".into(),
            ));
        }
        let digest = DescriptorDigest::from_descriptors(&self.descriptors)?;
        if digest.as_str() != self.descriptor_sha256 {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "component descriptor digest does not match signed metadata".into(),
            ));
        }
        for capability in &self.capabilities {
            if !self.permissions.contains(capability) {
                return Err(SidecarLaunchError::WasmRunnerConfiguration(
                    "component capability is not present in its signed permissions".into(),
                ));
            }
        }
        self.limits.validate().map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration("runner limits are invalid".into())
        })?;
        Ok(())
    }

    fn component_manifest(&self) -> WasmComponentManifest {
        WasmComponentManifest {
            package_id: self.package_id.clone(),
            package_version: self.package_version.clone(),
            capabilities: self.capabilities.iter().cloned().collect(),
            permissions: self.permissions.iter().cloned().collect(),
            sha256: self
                .component_sha256
                .strip_prefix("sha256:")
                .unwrap_or(&self.component_sha256)
                .to_ascii_lowercase(),
            wit_package: WIT_PACKAGE.into(),
            wit_version: WIT_VERSION.into(),
        }
    }

    fn read_verified_component(&self, max_bytes: usize) -> Result<Vec<u8>, SidecarLaunchError> {
        let metadata = fs::symlink_metadata(&self.component_path).map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration(
                "verified component file is unavailable".into(),
            )
        })?;
        if !metadata.file_type().is_file() || metadata.file_type().is_symlink() {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "verified component path must be a regular file".into(),
            ));
        }
        let file = File::open(&self.component_path).map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration(
                "verified component file cannot be opened".into(),
            )
        })?;
        let length = file
            .metadata()
            .map_err(|_| {
                SidecarLaunchError::WasmRunnerConfiguration(
                    "verified component file metadata is unavailable".into(),
                )
            })?
            .len();
        if length > max_bytes as u64 {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "verified component exceeds its configured size limit".into(),
            ));
        }
        let mut bytes = Vec::with_capacity(usize::try_from(length).unwrap_or(max_bytes));
        file.take(max_bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| {
                SidecarLaunchError::WasmRunnerConfiguration(
                    "verified component file could not be read".into(),
                )
            })?;
        if bytes.len() > max_bytes {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "verified component exceeds its configured size limit".into(),
            ));
        }
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
        let expected = if self.component_sha256.starts_with("sha256:") {
            self.component_sha256.to_ascii_lowercase()
        } else {
            format!("sha256:{}", self.component_sha256.to_ascii_lowercase())
        };
        if digest != expected {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "verified component digest changed before runner startup".into(),
            ));
        }
        Ok(bytes)
    }

    fn package(self, component_path: &Path) -> Result<WasmComponentPackage, SidecarLaunchError> {
        let namespace = self
            .descriptors
            .first()
            .and_then(|descriptor| descriptor.kind.split_once(':'))
            .map(|(namespace, _)| namespace.to_ascii_lowercase())
            .ok_or_else(|| {
                SidecarLaunchError::WasmRunnerConfiguration(
                    "component descriptors must use a namespaced kind".into(),
                )
            })?;
        if self.descriptors.iter().any(|descriptor| {
            descriptor
                .kind
                .split_once(':')
                .is_none_or(|(candidate, _)| !candidate.eq_ignore_ascii_case(&namespace))
        }) {
            return Err(SidecarLaunchError::WasmRunnerConfiguration(
                "component descriptors must share one namespace".into(),
            ));
        }
        let mut manifest =
            ConnectorPackageManifest::new(self.package_id, namespace, self.package_version);
        manifest.capabilities = self.capabilities;
        manifest.permissions = self.permissions;
        manifest.execution_modes = BTreeSet::from([ExecutionMode::Wasm]);
        manifest.required_services = self
            .descriptors
            .iter()
            .flat_map(|descriptor| descriptor.required_ports.iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        manifest.error_codes = self
            .descriptors
            .iter()
            .flat_map(|descriptor| descriptor.error_codes.iter().cloned())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        manifest.capability_requirements = self
            .descriptors
            .iter()
            .flat_map(|descriptor| descriptor.capability_requirements.iter().cloned())
            .collect();
        let operators = self
            .descriptors
            .into_iter()
            .map(|descriptor| {
                ConnectorOperatorDefinition::new(
                    descriptor,
                    Arc::new(|_| Ok(())),
                    None,
                    vec![BackendDescriptor::Wasm {
                        component: component_path.display().to_string(),
                    }],
                )
            })
            .collect();
        Ok(WasmComponentPackage {
            manifest,
            operators,
        })
    }
}

pub(crate) async fn run_wasm_component_from_env() -> Result<(), SidecarLaunchError> {
    let metadata = WasmRunnerMetadata::from_environment()?;
    metadata.validate()?;
    let bytes = metadata.read_verified_component(metadata.limits.max_component_bytes)?;
    let component_manifest = metadata.component_manifest();
    component_manifest.validate().map_err(|_| {
        SidecarLaunchError::WasmRunnerConfiguration("component manifest is invalid".into())
    })?;
    let host = Arc::new(
        ComponentHost::new_with_policy_and_bindings(
            metadata.limits.clone(),
            CapabilityPolicy::allow(metadata.capabilities.iter().map(String::as_str)),
            CapabilityBindings::default(),
        )
        .map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration(
                "component runtime could not be initialized".into(),
            )
        })?,
    );
    let loaded = host
        .load_async(bytes, component_manifest)
        .await
        .map_err(|_| {
            SidecarLaunchError::WasmRunnerConfiguration(
                "component failed runner verification or compilation".into(),
            )
        })?;
    let component_path = metadata.component_path.clone();
    let package = metadata.package(&component_path)?;
    let runner: Arc<dyn InvocationRunner> = Arc::new(WasmRunner::new(Arc::new(
        ComponentExecutor::new(host, loaded),
    )));
    SidecarLauncher::run_package_sidecar_with_runner(package, runner, ExecutionMode::Wasm).await
}

struct WasmComponentPackage {
    manifest: ConnectorPackageManifest,
    operators: Vec<ConnectorOperatorDefinition>,
}

impl ConnectorPackage for WasmComponentPackage {
    fn manifest(&self) -> &ConnectorPackageManifest {
        &self.manifest
    }

    fn operators(&self) -> &[ConnectorOperatorDefinition] {
        &self.operators
    }
}

#[cfg(test)]
mod tests {
    use super::WasmRunnerMetadata;
    use crate::plugin_host::SidecarLaunchError;
    use flektor_plugin_sdk::{DescriptorDigest, OperatorDescriptor};
    use std::collections::BTreeSet;
    use std::path::PathBuf;

    #[test]
    fn runner_metadata_rejects_capabilities_it_cannot_mediate_before_ready() {
        // Arrange
        let descriptors = vec![OperatorDescriptor {
            kind: "FLEKTOR.TEST:RUN".into(),
            schema_version: 1,
            ..OperatorDescriptor::default()
        }];
        let descriptor_sha256 = DescriptorDigest::from_descriptors(&descriptors)
            .expect("descriptor digest")
            .as_str()
            .to_owned();
        let metadata = WasmRunnerMetadata {
            package_id: "acme.wasm-connector".into(),
            package_version: "1.0.0".into(),
            component_path: PathBuf::from("/private/component.wasm"),
            component_sha256: format!("sha256:{}", "a".repeat(64)),
            descriptor_sha256,
            descriptors,
            capabilities: BTreeSet::from(["filesystem".into()]),
            permissions: BTreeSet::from(["filesystem".into()]),
            limits: Default::default(),
        };

        // Act
        let result = metadata.validate();

        // Assert
        assert!(matches!(
            result,
            Err(SidecarLaunchError::WasmRunnerConfiguration(_))
        ));
    }
}
