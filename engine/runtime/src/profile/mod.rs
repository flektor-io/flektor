mod validate;

#[cfg(test)]
mod tests;

pub use crate::configuration::{
    ProfileLevel, ProfileProvenance, RuntimeProfileBinding, SecretVersionSelector,
    VersionedSecretRef,
};
pub use crate::domain::context::{ProfileScope, RuntimeProfileRef};
pub use crate::domain::context::{ProfileSelector, ProfileVersionSelector};
pub use validate::{
    MAX_PROFILE_COMPONENT_BYTES, MAX_SECRET_REFS, ProfileContext, effective_selector,
    validate_binding,
};
