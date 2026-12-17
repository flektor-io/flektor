use std::collections::BTreeMap;
use std::env::var;
use std::sync::Arc;

use flektor_contracts::ports::{SecretError, SecretString};
use flektor_plugin_sdk::{CAPABILITY_UNAUTHORIZED, SecretHandleResolver};

use super::super::EnvironmentSource;
use super::EnvSecretHandles;

struct Environment;

impl EnvironmentSource for Environment {
    fn value(&self, name: &str) -> Result<Option<SecretString>, SecretError> {
        match name {
            "TOKEN" => Ok(Some(SecretString::new("sensitive-value"))),
            "ACME_STRIPE_KEY" => Ok(Some(SecretString::new("acme-value"))),
            "GLOBEX_STRIPE_KEY" => Ok(Some(SecretString::new("globex-value"))),
            "EMPTY" => Ok(Some(SecretString::new(""))),
            "INVALID" => Err(SecretError::InvalidFormat("sensitive-value".into())),
            _ => Ok(None),
        }
    }
    fn present(&self, _: &str) -> Result<bool, SecretError> {
        Ok(false)
    }
}

#[test]
fn connector_profile_secret_handles_resolve_at_invocation_and_reject_invalid_values_without_leaking()
 {
    // Arrange
    let resolver = EnvSecretHandles::with_source(Arc::new(Environment));
    let _process_resolver = EnvSecretHandles::default();
    // Act
    let resolved = resolver.resolve("TOKEN").expect("secret");
    let connector_handle = resolver.resolve("@secret.TOKEN").expect("connector handle");
    let handles = ["", ".", "..", "../TOKEN", "MISSING", "EMPTY", "INVALID"];
    let errors = handles.map(|handle| resolver.resolve(handle));

    // Assert
    assert_eq!(resolved, b"sensitive-value");
    assert_eq!(connector_handle, b"sensitive-value");
    for (handle, result) in handles.into_iter().zip(errors) {
        let error = result.expect_err("invalid handle");
        assert!(!error.message.contains("sensitive-value"));
        assert!(!error.message.contains(handle) || handle.is_empty());
        if handle != "INVALID" {
            assert_eq!(error.code, CAPABILITY_UNAUTHORIZED);
        }
    }
}

#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "The test compares the resolver with the real process environment."
)]
fn default_handle_resolver_can_read_any_valid_process_environment_name() {
    let expected = var("PATH").expect("test process PATH");
    let resolver = EnvSecretHandles::default();

    let actual = resolver.resolve("PATH").expect("PATH handle");

    assert_eq!(actual, expected.as_bytes());
}

#[test]
fn organization_allowlists_gate_environment_secret_resolution() {
    // Arrange
    let allowlists = BTreeMap::from([
        ("acme".into(), vec!["env:ACME_*".into()]),
        ("globex".into(), vec!["env:GLOBEX_*".into()]),
    ]);
    let resolver = EnvSecretHandles::with_allowlists(Arc::new(Environment), allowlists)
        .expect("valid allowlist");

    // Act
    let allowed = resolver.resolve_for_organization("acme", "env:ACME_STRIPE_KEY");
    let bare_allowed = resolver.resolve_for_organization("acme", "ACME_STRIPE_KEY");
    let connector_allowed = resolver.resolve_for_organization("acme", "@secret.ACME_STRIPE_KEY");
    let cross_tenant = resolver.resolve_for_organization("acme", "@secret.GLOBEX_STRIPE_KEY");
    let unconfigured = resolver.resolve_for_organization("unknown", "ACME_STRIPE_KEY");

    // Assert
    assert_eq!(allowed.expect("allowlisted secret"), b"acme-value");
    assert_eq!(connector_allowed.expect("connector handle"), b"acme-value");
    assert_eq!(
        bare_allowed.expect("bare environment handle"),
        b"acme-value"
    );
    for denied in [cross_tenant, unconfigured] {
        let error = denied.expect_err("secret must be denied");
        assert_eq!(error.code, CAPABILITY_UNAUTHORIZED);
        assert!(!error.message.contains("GLOBEX"));
    }
}

#[test]
fn no_organization_allowlist_denies_resolution_and_invalid_patterns_are_rejected() {
    // Arrange
    let resolver = EnvSecretHandles::with_source(Arc::new(Environment));
    let invalid_allowlist = BTreeMap::from([("acme".into(), vec!["env:ACME KEY".into()])]);

    // Act
    let denied = resolver.resolve_for_organization("acme", "TOKEN");
    let invalid = EnvSecretHandles::with_allowlists(Arc::new(Environment), invalid_allowlist);

    // Assert
    assert_eq!(
        denied.expect_err("missing org allowlist").code,
        CAPABILITY_UNAUTHORIZED
    );
    assert!(invalid.is_err());
}

#[test]
fn removing_one_organization_allowlist_preserves_other_organizations() {
    let allowlists = BTreeMap::from([
        ("acme".into(), vec!["env:ACME_*".into()]),
        ("globex".into(), vec!["env:GLOBEX_*".into()]),
    ]);
    let resolver = EnvSecretHandles::with_allowlists(Arc::new(Environment), allowlists)
        .expect("valid allowlists");

    let removed = resolver.remove_organization_allowlist("acme");
    let acme = resolver.resolve_for_organization("acme", "ACME_STRIPE_KEY");
    let globex = resolver.resolve_for_organization("globex", "GLOBEX_STRIPE_KEY");
    let unscoped = resolver.resolve("GLOBEX_STRIPE_KEY");

    assert!(removed.expect("remove allowlist"));
    assert!(
        !resolver
            .organization_allowlist_configured("acme")
            .expect("query allowlist")
    );
    assert!(acme.is_err());
    assert!(unscoped.is_err());
    assert_eq!(globex.expect("globex policy remains"), b"globex-value");
}
