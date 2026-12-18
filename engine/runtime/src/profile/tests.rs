use chrono::{TimeZone, Utc};

use crate::contracts::configuration::ResolvedSecret;
use crate::contracts::ports::SecretString;
use crate::contracts::ports::{RuntimeCapability, RuntimeCapabilitySet};
use crate::domain::error::CoreError;
use crate::domain::workflow::{DocumentHash, LimitSet, WorkflowDocument};

use crate::configuration::{
    ProfileLevel, ProfileProvenance, RuntimeProfileBinding, SecretVersionSelector,
    VersionedSecretRef,
};
use crate::domain::context::{
    ProfileScope, ProfileSelector, ProfileVersionSelector, RuntimeProfileRef,
};
use crate::profile::validate::{
    MAX_PROFILE_COMPONENT_BYTES, MAX_SECRET_REFS, ProfileContext, validate_binding,
};

fn capabilities(names: &[&str]) -> RuntimeCapabilitySet {
    RuntimeCapabilitySet::parse(&names.iter().map(|name| (*name).into()).collect::<Vec<_>>())
        .expect("fixture capabilities are valid")
}

fn binding() -> RuntimeProfileBinding {
    RuntimeProfileBinding {
        requested: ProfileSelector::new("payments"),
        effective: RuntimeProfileRef {
            profile_id: "payments".into(),
            version: 7,
            scope: ProfileScope::new("tenant-a", Some("production".into())),
            fingerprint: "sha256:aa".into(),
        },
        config_fingerprint: "sha256:bb".into(),
        secret_refs: vec![
            VersionedSecretRef::new("payments/api-key", "API_KEY", 3)
                .expect("test secret reference"),
        ],
        capabilities: capabilities(&["http"]),
        provenance: Vec::new(),
        resolved_at: Utc.with_ymd_and_hms(2026, 8, 18, 0, 0, 0).unwrap(),
    }
}

fn context() -> ProfileContext {
    ProfileContext::new("tenant-a", "production")
}

#[test]
fn latest_at_admission_must_be_pinned_before_validation() {
    let mut candidate = binding();
    candidate.effective.version = 0;
    let error = validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect_err("an unfixed version cannot be admitted");
    assert!(matches!(error, CoreError::RuntimeProfileConflict { .. }));
}

#[test]
fn a_pinned_selector_rejects_a_different_effective_version() {
    let mut candidate = binding();
    candidate.requested.version = ProfileVersionSelector::Pinned(6);
    let error = validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect_err("requested and resolved pins do not match");
    assert!(matches!(
        error,
        CoreError::ProfileVersionUnavailable { version, .. } if version == "6"
    ));
}

#[test]
fn tenant_and_namespace_cannot_cross() {
    let candidate = binding();
    let error = validate_binding(
        &candidate,
        &ProfileContext::new("tenant-b", "production"),
        &capabilities(&["http"]),
    )
    .expect_err("a profile from another tenant cannot be admitted");
    assert!(matches!(error, CoreError::RuntimeProfileScopeDenied { .. }));

    let error = validate_binding(
        &candidate,
        &ProfileContext::new("tenant-a", "staging"),
        &capabilities(&["http"]),
    )
    .expect_err("a profile from another namespace cannot be admitted");
    assert!(matches!(error, CoreError::RuntimeProfileScopeDenied { .. }));
}

#[test]
fn a_tenant_wide_profile_serves_any_namespace() {
    let mut candidate = binding();
    candidate.effective.scope.namespace = None;
    validate_binding(
        &candidate,
        &ProfileContext::new("tenant-a", "staging"),
        &capabilities(&["http"]),
    )
    .expect("a tenant-wide profile is valid in staging");
}

#[test]
fn a_capability_the_deployment_lacks_is_rejected() {
    let mut candidate = binding();
    candidate.capabilities = capabilities(&["http", "sql"]);
    let error = validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect_err("the deployment does not pin SQL");
    assert!(matches!(
        error,
        CoreError::CapabilityIncompatible { capability, .. } if capability == "sql"
    ));
}

#[test]
fn a_target_name_cannot_be_bound_twice() {
    let mut candidate = binding();
    candidate
        .secret_refs
        .push(VersionedSecretRef::new("payments/other", "API_KEY", 1).expect("secret reference"));
    let error = validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect_err("a duplicate destination cannot be admitted");
    assert!(matches!(error, CoreError::RuntimeProfileConflict { .. }));
}

#[test]
fn a_secret_left_unpinned_is_rejected() {
    let mut candidate = binding();
    candidate.secret_refs[0].version = SecretVersionSelector::LatestAtAdmission;
    let error = validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect_err("a secret without a pinned version cannot be admitted");
    assert!(matches!(error, CoreError::RuntimeProfileConflict { .. }));
}

#[test]
fn the_identity_fingerprint_moves_with_the_pinned_versions() {
    let base = binding();
    let mut rotated = binding();
    rotated.secret_refs[0] =
        VersionedSecretRef::new("payments/api-key", "API_KEY", 4).expect("secret reference");
    assert_ne!(
        base.identity_fingerprint().expect("binding identity"),
        rotated.identity_fingerprint().expect("binding identity")
    );

    let mut other_profile_version = binding();
    other_profile_version.effective.version = 8;
    assert_ne!(
        base.identity_fingerprint().expect("binding identity"),
        other_profile_version
            .identity_fingerprint()
            .expect("binding identity")
    );

    let mut later = binding();
    later.resolved_at = Utc.with_ymd_and_hms(2026, 9, 1, 12, 0, 0).unwrap();
    assert_eq!(
        base.identity_fingerprint().expect("binding identity"),
        later.identity_fingerprint().expect("binding identity")
    );
}

#[test]
fn a_target_outside_the_allowlist_is_refused_before_resolving() {
    let candidate = binding();
    ResolvedSecret::check_targets(&candidate, ["API_KEY"])
        .expect("the declared destination is allowed");
    let error = ResolvedSecret::check_targets(&candidate, ["ROOT_PASSWORD"])
        .expect_err("an undeclared destination cannot be resolved");
    assert!(matches!(
        error,
        CoreError::SecretReferenceNotFound { secret } if secret == "ROOT_PASSWORD"
    ));
}

#[test]
fn the_scope_carries_the_redaction_id_of_each_secret() {
    let candidate = binding();
    let scope = ResolvedSecret::bounded_scope(
        &candidate,
        vec![ResolvedSecret {
            target_name: "API_KEY".into(),
            value: SecretString::new("hunter2"),
        }],
        &LimitSet::default(),
    )
    .expect("the scoped value is constructed");

    let expected = &candidate.secret_refs[0].redaction_id;
    assert_eq!(scope.redaction_id("API_KEY"), Some(expected.as_str()));

    let redacted = scope.redact_text("token=hunter2");
    assert!(!redacted.contains("hunter2"));
    assert!(redacted.contains(expected));
}

#[test]
fn resolution_limits_are_enforced() {
    let candidate = binding();
    let limits = LimitSet {
        secret_value_bytes: 4,
        ..LimitSet::default()
    };
    let error = ResolvedSecret::bounded_scope(
        &candidate,
        vec![ResolvedSecret {
            target_name: "API_KEY".into(),
            value: SecretString::new("hunter2"),
        }],
        &limits,
    )
    .expect_err("the value exceeds the limit");
    assert!(matches!(
        error,
        CoreError::SecretResolutionLimitExceeded { limit, .. } if limit == "secret_value_bytes"
    ));
}

#[test]
fn a_missing_required_secret_fails_the_attempt() {
    let candidate = binding();
    let error = ResolvedSecret::bounded_scope(&candidate, Vec::new(), &LimitSet::default())
        .expect_err("a required secret is missing");
    assert!(matches!(
        error,
        CoreError::SecretReferenceNotFound { secret } if secret == "API_KEY"
    ));
}

#[test]
fn an_optional_secret_may_be_absent() {
    let mut candidate = binding();
    candidate.secret_refs[0] = VersionedSecretRef::new("payments/api-key", "API_KEY", 3)
        .expect("secret reference")
        .optional();
    let scope = ResolvedSecret::bounded_scope(&candidate, Vec::new(), &LimitSet::default())
        .expect("an optional secret may be missing");
    assert!(scope.is_empty());
}

#[test]
fn the_redaction_id_is_derived_from_the_reference_not_the_value() {
    let left = VersionedSecretRef::new("payments/api-key", "API_KEY", 3).expect("secret reference");
    let right =
        VersionedSecretRef::new("payments/api-key", "OTHER_NAME", 3).expect("secret reference");
    assert_eq!(left.redaction_id, right.redaction_id);

    let rotated =
        VersionedSecretRef::new("payments/api-key", "API_KEY", 4).expect("secret reference");
    assert_ne!(left.redaction_id, rotated.redaction_id);
}

#[test]
fn capability_set_difference_answers_what_the_deployment_lacks() {
    let profile = capabilities(&["http", "sql"]);
    let deployment = capabilities(&["http"]);
    let missing = profile.difference(&deployment).collect::<Vec<_>>();
    assert_eq!(missing, vec![&RuntimeCapability::Extension("sql".into())]);
    assert!(!profile.is_subset(&deployment));
    assert!(deployment.is_subset(&profile));
}

#[test]
fn the_document_can_declare_a_runtime_profile() {
    let document: WorkflowDocument = serde_json::from_value(serde_json::json!({
        "api_version": "1.0.0",
        "workflow": {
            "id": "payments",
            "event_schema": {
                "type": "object"
            },
            "runtime_profile": {
                "profileId": "payments",
                "version": {
                    "kind": "pinned",
                    "value": 7
                }
            },
            "entry": [
                "Fetch"
            ]
        },
        "nodes": [
            {
                "id": "Fetch",
                "operation": "mapping",
                "input": {
                    "values": {}
                }
            }
        ]
    }))
    .expect("the profile document is valid");

    let selector = document
        .workflow
        .runtime_profile
        .as_ref()
        .expect("the selector is preserved");
    assert_eq!(selector.canonical(), "payments@7");

    let mut other = document.clone();
    other.workflow.runtime_profile = Some(ProfileSelector::pinned("payments", 8));
    assert_ne!(
        DocumentHash::semantic_fingerprint(&document).unwrap(),
        DocumentHash::semantic_fingerprint(&other).unwrap()
    );
}

#[test]
fn a_monotonic_inheritance_chain_is_accepted() {
    let mut candidate = binding();
    candidate.provenance = vec![
        ProfileProvenance::new(ProfileLevel::Global, "base", 1),
        ProfileProvenance::new(ProfileLevel::Tenant, "tenant-defaults", 4),
        ProfileProvenance::new(ProfileLevel::Workflow, "payments", 7),
    ];
    validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect("the chain advances by level and ends at the effective profile");
}

#[test]
fn an_inheritance_cycle_is_rejected() {
    let mut repeated = binding();
    repeated.provenance = vec![
        ProfileProvenance::new(ProfileLevel::Global, "payments", 7),
        ProfileProvenance::new(ProfileLevel::Tenant, "other", 1),
        ProfileProvenance::new(ProfileLevel::Workflow, "payments", 7),
    ];
    let error = validate_binding(&repeated, &context(), &capabilities(&["http"]))
        .expect_err("a repeated profile in the chain is a cycle");
    assert!(matches!(
        error,
        CoreError::RuntimeProfileConflict { reason } if reason.contains("cycle")
    ));

    let mut backwards = binding();
    backwards.provenance = vec![
        ProfileProvenance::new(ProfileLevel::Workflow, "a", 1),
        ProfileProvenance::new(ProfileLevel::Tenant, "payments", 7),
    ];
    let error = validate_binding(&backwards, &context(), &capabilities(&["http"]))
        .expect_err("inheritance cannot move to a lower level");
    assert!(matches!(
        error,
        CoreError::RuntimeProfileConflict { reason } if reason.contains("monotonic")
    ));

    let mut duplicated_level = binding();
    duplicated_level.provenance = vec![
        ProfileProvenance::new(ProfileLevel::Tenant, "a", 1),
        ProfileProvenance::new(ProfileLevel::Tenant, "payments", 7),
    ];
    assert!(
        validate_binding(&duplicated_level, &context(), &capabilities(&["http"])).is_err(),
        "a repeated level does not produce a deterministic chain"
    );
}

#[test]
fn the_chain_must_end_at_the_effective_profile() {
    let mut candidate = binding();
    candidate.provenance = vec![
        ProfileProvenance::new(ProfileLevel::Global, "base", 1),
        ProfileProvenance::new(ProfileLevel::Workflow, "otro", 2),
    ];
    let error = validate_binding(&candidate, &context(), &capabilities(&["http"]))
        .expect_err("the chain ends at a different profile");
    assert!(matches!(error, CoreError::RuntimeProfileConflict { .. }));
}

#[test]
fn the_provenance_moves_the_identity_fingerprint() {
    let plain = binding();
    let mut inherited = binding();
    inherited.provenance = vec![
        ProfileProvenance::new(ProfileLevel::Tenant, "tenant-defaults", 4),
        ProfileProvenance::new(ProfileLevel::Workflow, "payments", 7),
    ];
    assert_ne!(
        plain.identity_fingerprint().expect("binding identity"),
        inherited.identity_fingerprint().expect("binding identity")
    );
}

#[test]
fn binding_validation_rejects_each_untrusted_profile_and_secret_shape() {
    let mut candidate = binding();
    candidate.requested.profile_id = "other".into();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.effective.version = 0;
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.requested.version = ProfileVersionSelector::Pinned(6);
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.effective.fingerprint.clear();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.config_fingerprint.clear();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.effective.scope.tenant.clear();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.effective.scope.tenant = "x".repeat(MAX_PROFILE_COMPONENT_BYTES + 1);
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.effective.scope.namespace = Some("x".repeat(MAX_PROFILE_COMPONENT_BYTES + 1));
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.effective.scope.tenant = "tenant-b".into();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.effective.scope.namespace = Some("staging".into());
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.requested.namespace = Some("staging".into());
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.provenance = vec![ProfileProvenance::new(ProfileLevel::Global, "", 0)];
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.secret_refs = vec![VersionedSecretRef::default()];
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
    let mut candidate = binding();
    candidate.secret_refs[0].redaction_id.clear();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.secret_refs[0].version = SecretVersionSelector::LatestAtAdmission;
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate
        .secret_refs
        .push(VersionedSecretRef::new("payments/other", "API_KEY", 2).expect("secret reference"));
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.secret_refs = (0..=MAX_SECRET_REFS)
        .map(|index| {
            VersionedSecretRef::new(format!("secret/{index}"), format!("KEY_{index}"), 1)
                .expect("secret reference")
        })
        .collect();
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());

    let mut candidate = binding();
    candidate.capabilities = capabilities(&["sql"]);
    assert!(validate_binding(&candidate, &context(), &capabilities(&["http"])).is_err());
}
