use crate::plugin_manager::PluginError;
use crate::plugin_manager::manager::PluginVersionRef;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as EngineGeneralPurposeSTANDARD;
use std::collections::BTreeSet;
use thiserror::Error;

#[derive(Clone, Debug, Default)]
pub struct PluginPins {
    active: BTreeSet<(String, String, Option<String>, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackagePinIdentity {
    pub package: PluginVersionRef,
    pub artifact_digest: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PinUsageError {
    #[error("active execution pin usage is unavailable")]
    Unavailable,
}

pub trait PinUsageQuery: Send + Sync {
    fn active_executions(&self, package: &PackagePinIdentity)
    -> Result<Vec<String>, PinUsageError>;
}

impl PluginPins {
    pub fn pin(
        &mut self,
        package_id: impl Into<String>,
        version: impl Into<String>,
        execution: impl Into<String>,
    ) {
        self.active
            .insert((package_id.into(), version.into(), None, execution.into()));
    }

    pub fn pin_verified(
        &mut self,
        package_id: impl Into<String>,
        version: impl Into<String>,
        artifact_digest: impl Into<String>,
        execution: impl Into<String>,
    ) {
        self.active.insert((
            package_id.into(),
            version.into(),
            Some(artifact_digest.into()),
            execution.into(),
        ));
    }

    pub fn unpin_execution(&mut self, execution: &str) {
        self.active.retain(|(_, _, _, owner)| owner != execution);
    }

    pub fn is_pinned(&self, package_id: &str, version: &str) -> bool {
        self.active
            .iter()
            .any(|(id, candidate, _, _)| id == package_id && candidate == version)
    }
}

impl PinUsageQuery for PluginPins {
    fn active_executions(
        &self,
        package: &PackagePinIdentity,
    ) -> Result<Vec<String>, PinUsageError> {
        Ok(self
            .active
            .iter()
            .filter(|(id, version, digest, _)| {
                id == &package.package.package_id
                    && version == &package.package.version
                    && digest
                        .as_ref()
                        .is_none_or(|digest| digest == &package.artifact_digest)
            })
            .map(|(_, _, _, execution)| execution.clone())
            .collect())
    }
}

pub struct PluginSignature;

impl PluginSignature {
    pub fn decode(base64_signature: &str) -> Result<Vec<u8>, PluginError> {
        EngineGeneralPurposeSTANDARD
            .decode(base64_signature)
            .map_err(|_error| {
                PluginError::Invalid(format!(
                    "invalid detached signature: {error}",
                    error = "<redacted>"
                ))
            })
    }
}
