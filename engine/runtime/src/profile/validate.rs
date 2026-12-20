use crate::contracts::ports::RuntimeCapabilitySet;
use crate::domain::error::CoreError;
use std::collections::BTreeSet;

use crate::configuration::RuntimeProfileBinding;
use crate::domain::context::{ProfileLevel, ProfileSelector};

pub const MAX_PROFILE_COMPONENT_BYTES: usize = 128;

pub const MAX_SECRET_REFS: usize = 64;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProfileContext {
    pub tenant: String,
    pub namespace: String,
}

impl ProfileContext {
    pub fn new(tenant: impl Into<String>, namespace: impl Into<String>) -> Self {
        Self {
            tenant: tenant.into(),
            namespace: namespace.into(),
        }
    }

    fn canonical(&self) -> String {
        format!("{}:{}", self.tenant, self.namespace)
    }
}

pub fn validate_binding(
    binding: &RuntimeProfileBinding,
    context: &ProfileContext,
    deployment: &RuntimeCapabilitySet,
) -> Result<(), CoreError> {
    binding.requested.validate()?;
    validate_requested_matches_effective(binding)?;
    validate_scope(binding, context)?;
    validate_provenance(binding)?;
    validate_secret_refs(binding)?;
    validate_capabilities(binding, deployment)?;
    Ok(())
}

#[expect(
    clippy::expect_used,
    reason = "Input has already been checked as non-empty."
)]
fn validate_provenance(binding: &RuntimeProfileBinding) -> Result<(), CoreError> {
    if binding.provenance.is_empty() {
        return Ok(());
    }
    let mut seen = BTreeSet::new();
    let mut previous: Option<ProfileLevel> = None;
    for entry in &binding.provenance {
        if entry.profile_id.trim().is_empty() || entry.version == 0 {
            return Err(CoreError::RuntimeProfileConflict {
                reason: format!(
                    "provenance entry at level {} needs a profile id and a pinned version",
                    entry.level.as_str()
                ),
            });
        }
        if !seen.insert(entry.key()) {
            return Err(CoreError::RuntimeProfileConflict {
                reason: format!(
                    "inheritance cycle: {}@{} appears twice in the chain",
                    entry.profile_id, entry.version
                ),
            });
        }
        if let Some(previous) = previous
            && entry.level <= previous
        {
            return Err(CoreError::RuntimeProfileConflict {
                reason: format!(
                    "inheritance is not monotonic: {} follows {}",
                    entry.level.as_str(),
                    previous.as_str()
                ),
            });
        }
        previous = Some(entry.level);
    }
    let last = binding
        .provenance
        .last()
        .expect("the string is nonempty here");
    if last.profile_id != binding.effective.profile_id || last.version != binding.effective.version
    {
        return Err(CoreError::RuntimeProfileConflict {
            reason: format!(
                "the inheritance chain ends at {}@{} but the effective profile is {}@{}",
                last.profile_id,
                last.version,
                binding.effective.profile_id,
                binding.effective.version
            ),
        });
    }
    Ok(())
}

fn validate_requested_matches_effective(binding: &RuntimeProfileBinding) -> Result<(), CoreError> {
    let requested = &binding.requested;
    let effective = &binding.effective;
    if requested.profile_id != effective.profile_id {
        return Err(CoreError::RuntimeProfileConflict {
            reason: format!(
                "requested profile {} resolved to {}",
                requested.profile_id, effective.profile_id
            ),
        });
    }
    if effective.version == 0 {
        return Err(CoreError::RuntimeProfileConflict {
            reason: format!(
                "profile {} resolved to version 0; latest_at_admission must be pinned before admission",
                effective.profile_id
            ),
        });
    }
    if !requested.version.accepts(effective.version) {
        return Err(CoreError::ProfileVersionUnavailable {
            profile: effective.profile_id.clone(),
            version: requested
                .version
                .pinned()
                .map_or_else(|| "latest".into(), |version| version.to_string()),
        });
    }
    if effective.fingerprint.trim().is_empty() || binding.config_fingerprint.trim().is_empty() {
        return Err(CoreError::RuntimeProfileConflict {
            reason: format!(
                "profile {} is missing a profile or config fingerprint",
                effective.profile_id
            ),
        });
    }
    Ok(())
}

fn validate_scope(
    binding: &RuntimeProfileBinding,
    context: &ProfileContext,
) -> Result<(), CoreError> {
    let scope = &binding.effective.scope;
    let profile = binding.effective.profile_id.clone();
    if scope.tenant.trim().is_empty() {
        return Err(CoreError::RuntimeProfileScopeDenied {
            profile,
            scope: context.canonical(),
            reason: "profile scope has no tenant".into(),
        });
    }
    if scope.tenant.len() > MAX_PROFILE_COMPONENT_BYTES
        || scope
            .namespace
            .as_ref()
            .is_some_and(|namespace| namespace.len() > MAX_PROFILE_COMPONENT_BYTES)
    {
        return Err(CoreError::RuntimeProfileScopeDenied {
            profile,
            scope: context.canonical(),
            reason: format!("scope components exceed {MAX_PROFILE_COMPONENT_BYTES} bytes"),
        });
    }
    if scope.tenant != context.tenant {
        return Err(CoreError::RuntimeProfileScopeDenied {
            profile,
            scope: context.canonical(),
            reason: format!("profile belongs to tenant {}", scope.tenant),
        });
    }

    if let Some(namespace) = &scope.namespace
        && namespace != &context.namespace
    {
        return Err(CoreError::RuntimeProfileScopeDenied {
            profile,
            scope: context.canonical(),
            reason: format!("profile belongs to namespace {namespace}"),
        });
    }

    if let Some(namespace) = &binding.requested.namespace
        && namespace != &context.namespace
    {
        return Err(CoreError::RuntimeProfileScopeDenied {
            profile: binding.requested.profile_id.clone(),
            scope: context.canonical(),
            reason: format!("selector requested namespace {namespace}"),
        });
    }
    Ok(())
}

fn validate_secret_refs(binding: &RuntimeProfileBinding) -> Result<(), CoreError> {
    if binding.secret_refs.len() > MAX_SECRET_REFS {
        return Err(CoreError::SecretResolutionLimitExceeded {
            limit: "secret_refs".into(),
            measured: binding.secret_refs.len(),
            max: MAX_SECRET_REFS,
        });
    }
    let mut targets = BTreeSet::new();
    for reference in &binding.secret_refs {
        if reference.secret_id.trim().is_empty() || reference.target_name.trim().is_empty() {
            return Err(CoreError::RuntimeProfileConflict {
                reason: "secret references need a secret id and a target name".into(),
            });
        }
        if reference.redaction_id.trim().is_empty() {
            return Err(CoreError::RuntimeProfileConflict {
                reason: format!("secret {} has no redaction id", reference.secret_id),
            });
        }
        if reference.version.pinned().is_none() {
            return Err(CoreError::RuntimeProfileConflict {
                reason: format!(
                    "secret {} is still latest_at_admission; the host must pin it before admission",
                    reference.secret_id
                ),
            });
        }

        if !targets.insert(reference.target_name.as_str()) {
            return Err(CoreError::RuntimeProfileConflict {
                reason: format!("target name {} is bound twice", reference.target_name),
            });
        }
    }
    Ok(())
}

fn validate_capabilities(
    binding: &RuntimeProfileBinding,
    deployment: &RuntimeCapabilitySet,
) -> Result<(), CoreError> {
    if let Some(missing) = binding.capabilities.difference(deployment).next() {
        return Err(CoreError::CapabilityIncompatible {
            capability: missing.as_str().to_string(),
            reason: format!(
                "runtime profile {} requires a capability the pinned deployment does not provide",
                binding.effective.profile_id
            ),
        });
    }
    Ok(())
}

pub fn effective_selector(
    caller: Option<&ProfileSelector>,
    document: Option<&ProfileSelector>,
) -> Option<ProfileSelector> {
    caller.or(document).cloned()
}
