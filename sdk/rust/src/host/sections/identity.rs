use std::collections::BTreeSet;
#[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
use std::fs::read as FsRead;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::ScopeGrant;
#[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
use flektor_host::identity::{OidcIdentityVerifier, OidcOptions};
#[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
use flektor_host::protocol_impl::CONTROL_PROTOCOL;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::host::HostConfigError;

/// An OIDC identity provider and the callers that the Host grants access to.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostIdentityOptions {
    /// The `iss` claim that tokens must carry.
    pub issuer: String,
    /// The HTTPS address of the key set of the provider.
    pub jwks_url: String,
    /// A PEM file with the only certificate authorities that the key set request trusts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<String>,
    /// The subjects of the provider and their scope grants.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub callers: Vec<HostCallerOptions>,
}

/// One subject of the identity provider.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostCallerOptions {
    /// The `sub` claim of the caller.
    pub subject: String,
    /// What the caller may do.
    pub grants: Vec<ScopeGrant>,
}

impl HostIdentityOptions {
    /// Creates an identity provider using the platform certificate store.
    pub fn new(
        issuer: impl Into<String>,
        jwks_url: impl Into<String>,
        callers: Vec<HostCallerOptions>,
    ) -> Result<Self, HostConfigError> {
        let value = Self {
            issuer: issuer.into(),
            jwks_url: jwks_url.into(),
            ca_file: None,
            callers,
        };
        value
            .validate()
            .map_err(|_| HostConfigError::invalid("hostConfig.identity"))?;
        Ok(value)
    }

    /// Sets the PEM certificate-authority file for the JWKS request.
    #[must_use]
    pub fn with_ca_file(mut self, ca_file: impl Into<String>) -> Self {
        self.ca_file = Some(ca_file.into());
        self
    }

    /// Checks the provider address and the callers without reading a file or the network.
    pub(crate) fn validate(&self) -> Result<(), CoreError> {
        let invalid = |reason: &str| CoreError::InvalidCommand {
            reason: reason.into(),
        };
        let jwks_url =
            Url::parse(&self.jwks_url).map_err(|_| invalid("identity has an invalid value"))?;
        let safe_jwks_url = jwks_url.scheme() == "https"
            && jwks_url.host_str().is_some()
            && jwks_url.username().is_empty()
            && jwks_url.password().is_none()
            && jwks_url.query().is_none()
            && jwks_url.fragment().is_none()
            && self.jwks_url.len() <= 2_048;
        if self.issuer.trim().is_empty()
            || self.issuer.len() > 2_048
            || !safe_jwks_url
            || self.ca_file.as_ref().is_some_and(|path| {
                path.trim().is_empty() || path.len() > 4_096 || path.chars().any(char::is_control)
            })
        {
            return Err(invalid("identity requires an issuer and an HTTPS jwksUrl"));
        }
        #[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
        OidcOptions::new(jwks_url, [self.issuer.clone()], CONTROL_PROTOCOL)
            .map_err(|_| invalid("identity has an invalid value"))?;
        let mut subjects = BTreeSet::new();
        for caller in &self.callers {
            if caller.subject.trim().is_empty()
                || caller.grants.is_empty()
                || !subjects.insert(caller.subject.as_str())
            {
                return Err(invalid(
                    "each identity caller requires a unique subject and at least one grant",
                ));
            }
            for grant in &caller.grants {
                grant.validate()?;
            }
        }
        Ok(())
    }

    /// Creates the verifier of the tokens whose audience is the control protocol. It reads
    /// `caFile` but does not contact the provider: call `warm_up` before the Host listens.
    #[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
    pub fn verifier(&self) -> Result<OidcIdentityVerifier, CoreError> {
        let invalid = || CoreError::InvalidCommand {
            reason: "identity has an invalid value".into(),
        };
        let jwks_url = Url::parse(&self.jwks_url).map_err(|_| invalid())?;
        let mut options = OidcOptions::new(jwks_url, [self.issuer.clone()], CONTROL_PROTOCOL)
            .map_err(|_| invalid())?;
        if let Some(path) = &self.ca_file {
            let pem = FsRead(path).map_err(|_| CoreError::Store {
                reason: "the identity CA file is unreadable".into(),
            })?;
            options = options.with_root_certificates_pem(pem);
        }
        OidcIdentityVerifier::new(options).map_err(|_| invalid())
    }
}

impl HostCallerOptions {
    /// Creates a caller after validating its subject and grants.
    pub fn new(
        subject: impl Into<String>,
        grants: Vec<ScopeGrant>,
    ) -> Result<Self, HostConfigError> {
        let value = Self {
            subject: subject.into(),
            grants,
        };
        if value.subject.trim().is_empty() || value.grants.is_empty() {
            return Err(HostConfigError::invalid("hostConfig.identity.callers"));
        }
        for grant in &value.grants {
            grant
                .validate()
                .map_err(|_| HostConfigError::invalid("hostConfig.identity.callers.grants"))?;
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::HostIdentityOptions;

    fn options(value: Value) -> HostIdentityOptions {
        serde_json::from_value(value).expect("identity options")
    }

    #[test]
    fn identity_accepts_an_https_key_set_and_unique_callers() {
        // Arrange
        let identity = options(json!({
            "issuer": "https://issuer.example",
            "jwksUrl": "https://issuer.example/jwks",
            "callers": [{
                "subject": "orders-service",
                "grants": [{ "organization": "acme", "role": "workflow_user" }]
            }]
        }));

        // Act
        let result = identity.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn identity_rejects_a_plaintext_key_set_and_repeated_callers() {
        // Arrange
        let grants = json!([{ "organization": "acme", "role": "workflow_user" }]);
        let plaintext = options(json!({
            "issuer": "https://issuer.example",
            "jwksUrl": "http://issuer.example/jwks"
        }));
        let repeated = options(json!({
            "issuer": "https://issuer.example",
            "jwksUrl": "https://issuer.example/jwks",
            "callers": [
                { "subject": "orders-service", "grants": grants },
                { "subject": "orders-service", "grants": grants }
            ]
        }));

        // Act
        let results = [plaintext.validate(), repeated.validate()];

        // Assert
        assert!(results.iter().all(Result::is_err));
    }
}
