use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use super::{EnvironmentSource, ProcessEnvironment, validate_name};
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};

pub struct EnvSecretHandles {
    source: Arc<dyn EnvironmentSource>,
    allowlists: Arc<RwLock<BTreeMap<String, Vec<String>>>>,
    organization_policy: bool,
}

impl EnvSecretHandles {
    pub fn with_source(source: Arc<dyn EnvironmentSource>) -> Self {
        Self {
            source,
            allowlists: Arc::new(RwLock::new(BTreeMap::new())),
            organization_policy: false,
        }
    }

    /// Builds an environment resolver with handle patterns grouped by organization.
    ///
    /// Patterns match full references such as `env:ACME_*`; a bare environment variable name
    /// or `@secret.NAME` is treated as its `env:` reference for connector profiles.
    pub fn with_allowlists(
        source: Arc<dyn EnvironmentSource>,
        allowlists: BTreeMap<String, Vec<String>>,
    ) -> Result<Self, OperatorError> {
        if allowlists.iter().any(|(organization, patterns)| {
            organization.is_empty()
                || organization.len() > 256
                || !organization.bytes().all(valid_identifier_byte)
                || patterns.len() > 256
                || patterns.iter().any(|pattern| !valid_pattern(pattern))
        }) {
            return Err(OperatorError::invalid(
                "secret allowlist configuration is invalid",
            ));
        }
        Ok(Self {
            source,
            allowlists: Arc::new(RwLock::new(allowlists)),
            organization_policy: true,
        })
    }

    /// Creates the managed local Host's allow-all environment policy for its own organization.
    pub fn allow_all_for_organization(
        organization: impl Into<String>,
    ) -> Result<Self, OperatorError> {
        let allowlists = BTreeMap::from([(organization.into(), vec!["*".into()])]);
        Self::with_allowlists(Arc::new(ProcessEnvironment), allowlists)
    }

    /// Reports whether an organization currently has a configured allowlist.
    pub fn organization_allowlist_configured(
        &self,
        organization: &str,
    ) -> Result<bool, OperatorError> {
        self.allowlists
            .read()
            .map(|allowlists| allowlists.contains_key(organization))
            .map_err(|_| OperatorError::capability_unauthorized("secret allowlist"))
    }

    /// Removes one organization's patterns while preserving other organizations' policy.
    pub fn remove_organization_allowlist(&self, organization: &str) -> Result<bool, OperatorError> {
        self.allowlists
            .write()
            .map(|mut allowlists| allowlists.remove(organization).is_some())
            .map_err(|_| OperatorError::capability_unauthorized("secret allowlist"))
    }
}

impl Default for EnvSecretHandles {
    fn default() -> Self {
        Self::with_source(Arc::new(ProcessEnvironment))
    }
}

impl SecretHandleResolver for EnvSecretHandles {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        let allowlists = self
            .allowlists
            .read()
            .map_err(|_| OperatorError::capability_unauthorized("secret handle"))?;
        if self.organization_policy {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        let name = environment_name(handle)?;
        let resolved = self.resolve_name(name);
        drop(allowlists);
        resolved
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        let allowlists = self
            .allowlists
            .read()
            .map_err(|_| OperatorError::capability_unauthorized("secret handle"))?;
        let Some(patterns) = allowlists.get(organization) else {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        };
        let name = environment_name(handle)?;
        let canonical_reference = format!("env:{name}");
        if !patterns
            .iter()
            .any(|pattern| wildcard_matches(pattern, &canonical_reference))
        {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        let resolved = self.resolve_name(name);
        drop(allowlists);
        resolved
    }
}

impl EnvSecretHandles {
    fn resolve_name(&self, name: &str) -> Result<Vec<u8>, OperatorError> {
        let value = self
            .source
            .value(name)
            .map_err(|_| OperatorError::new("FLEKTOR.SECRET.INVALID", "secret is not UTF-8"))?
            .ok_or_else(|| OperatorError::capability_unauthorized("secret handle"))?;
        if value.expose().is_empty() {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        // The neutral resolver transfers ownership of secret bytes to the selected provider.
        Ok(value.expose().as_bytes().to_vec())
    }
}

fn environment_name(handle: &str) -> Result<&str, OperatorError> {
    let name = handle
        .strip_prefix("env:")
        .or_else(|| handle.strip_prefix("@secret."))
        .unwrap_or(handle);
    validate_name(name).map_err(|_| OperatorError::capability_unauthorized("secret handle"))?;
    Ok(name)
}

fn valid_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

fn valid_pattern(pattern: &str) -> bool {
    !pattern.is_empty()
        && pattern.len() <= 512
        && pattern.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':' | b'/' | b'*')
        })
        && pattern.matches('*').count() <= 32
}

fn wildcard_matches(pattern: &str, value: &str) -> bool {
    let mut remaining = value;
    let mut segments = pattern.split('*').peekable();
    let mut first = true;
    while let Some(segment) = segments.next() {
        if segment.is_empty() {
            first = false;
            continue;
        }
        let Some(index) = remaining.find(segment) else {
            return false;
        };
        if first && !pattern.starts_with('*') && index != 0 {
            return false;
        }
        remaining = &remaining[index + segment.len()..];
        first = false;
        if segments.peek().is_none() && !pattern.ends_with('*') && !remaining.is_empty() {
            return false;
        }
    }
    pattern.starts_with('*')
        || pattern
            .split('*')
            .next()
            .is_none_or(|first| value.starts_with(first))
}

#[cfg(test)]
mod tests;
