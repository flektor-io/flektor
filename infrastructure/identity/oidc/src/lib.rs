//! OIDC token verification backed by bounded, HTTPS-fetched JSON Web Key Sets.
//!
//! This adapter authenticates callers only. Authorization remains a Host policy and is applied to
//! the verified principal by the existing authorization port.

mod jwks;
mod options;
mod replay;
mod verifier;

pub use options::{
    ClaimMapping, ClaimValueMapping, IdentityKindSource, OidcConfigurationError, OidcOptions,
    ReplayOptions,
};
pub use verifier::{OidcIdentityVerifier, OidcProviderError};
