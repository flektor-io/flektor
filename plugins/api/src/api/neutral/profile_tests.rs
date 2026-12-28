use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::plugins::api::{
    CAPABILITY_INVALID, CAPABILITY_SCHEMA_INCOMPATIBLE, CONNECTOR_PROFILE_VERSION,
    CapabilityProviderCatalog, ConnectorPackagePin, ConnectorProfile, ConnectorProviderBinding,
    HTTP_REQUEST_CAPABILITY, StaticConnectorPackage,
};

fn catalog() -> CapabilityProviderCatalog {
    let document: Value = serde_json::from_str(include_str!(
        "../../../../../contracts/1.0.0/capability-descriptors.json"
    ))
    .expect("catalog");
    let descriptor = document["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .find(|value| value["name"] == HTTP_REQUEST_CAPABILITY)
        .expect("HTTP")
        .clone();
    serde_json::from_value(json!({
        "protocol": "flektor.capability.v1", "contractVersion": "1.0.0",
        "provider": {"id": "reference-http", "version": "1.0.0"}, "capabilities": [descriptor]
    }))
    .expect("typed catalog")
}

fn profile() -> ConnectorProfile {
    let catalog = catalog();
    ConnectorProfile {
        packages: vec![ConnectorPackagePin {
            package_id: "flektor-http".into(),
            namespace: "flektor.http".into(),
            version: "1.0.0".into(),
            descriptor_digest: format!("sha256:{}", "a".repeat(64)),
            kinds: ["FLEKTOR.HTTP:REQUEST".into()].into(),
        }],
        bindings: vec![ConnectorProviderBinding::from_descriptor(
            catalog.provider,
            &catalog.capabilities[0],
        )],
        ..Default::default()
    }
}

#[test]
fn connector_profile_empty_defaults_have_an_explicit_version_and_round_trip() {
    // Arrange
    let empty: ConnectorProfile = serde_json::from_value(json!({})).expect("empty profile");

    // Act
    let validation = empty.validate();
    let wire = serde_json::to_value(&empty).expect("wire");
    let decoded: ConnectorProfile = serde_json::from_value(wire.clone()).expect("round trip");

    // Assert
    validation.expect("valid empty profile");
    assert_eq!(decoded, ConnectorProfile::default());
    assert_eq!(wire["contractVersion"], CONNECTOR_PROFILE_VERSION);
    assert_eq!(wire["packages"], json!([]));
    assert!(!decoded.allow_egress);
}

#[test]
fn connector_profile_provider_settings_are_versioned_and_package_scoped() {
    // Arrange
    let mut legacy = profile();
    legacy.contract_version = "1.0.0".into();
    let mut provider_settings = BTreeMap::new();
    provider_settings.insert(
        "flektor-http".into(),
        json!({"abiVersion": "flektor.python.abi/v1"}),
    );
    let mut versioned = profile();
    versioned.contract_version = "1.1.0".into();
    versioned.provider_settings = provider_settings.clone();

    // Act
    let legacy_valid = legacy.validate();
    let legacy_wire = serde_json::to_value(&legacy).expect("legacy wire");
    let versioned_valid = versioned.validate();
    let versioned_wire = serde_json::to_value(&versioned).expect("versioned wire");
    let decoded: ConnectorProfile =
        serde_json::from_value(versioned_wire.clone()).expect("configured profile round trip");
    let unpinned: ConnectorProfile = serde_json::from_value(json!({
        "contractVersion": "1.1.0",
        "packages": [],
        "providerSettings": {"other": {}}
    }))
    .expect("un-pinned settings deserialize before semantic validation");
    let legacy_settings: ConnectorProfile = serde_json::from_value(json!({
        "contractVersion": "1.0.0",
        "packages": [{
            "packageId": "flektor-http",
            "namespace": "flektor.http",
            "version": "1.0.0",
            "descriptorDigest": format!("sha256:{}", "a".repeat(64)),
            "kinds": ["FLEKTOR.HTTP:REQUEST"]
        }],
        "providerSettings": {"flektor-http": {}}
    }))
    .expect("legacy settings deserialize before semantic validation");

    // Assert
    legacy_valid.expect("legacy profile remains valid");
    versioned_valid.expect("v1.1 provider settings are valid");
    assert!(
        !legacy_wire
            .as_object()
            .expect("legacy object")
            .contains_key("providerSettings")
    );
    assert_eq!(versioned_wire["contractVersion"], "1.1.0");
    assert_eq!(decoded.provider_settings, provider_settings);
    assert_eq!(
        unpinned
            .validate()
            .expect_err("settings require a package pin")
            .code,
        CAPABILITY_INVALID
    );
    assert_eq!(
        legacy_settings
            .validate()
            .expect_err("v1.0 rejects settings")
            .code,
        CAPABILITY_INVALID
    );
}

#[test]
fn connector_profile_rejects_null_and_unknown_fields_in_every_declaration() {
    // Arrange
    let mut with_secret = serde_json::to_value(profile()).expect("wire");
    with_secret["secret"] = json!("forbidden");
    let mut package_field = serde_json::to_value(profile()).expect("wire");
    package_field["packages"][0]["client"] = json!({});
    let mut provider_field = serde_json::to_value(profile()).expect("wire");
    provider_field["bindings"][0]["token"] = json!("forbidden");
    let mut identity_field = serde_json::to_value(profile()).expect("wire");
    identity_field["bindings"][0]["provider"]["token"] = json!("forbidden");
    let declarations = [
        Value::Null,
        with_secret,
        package_field,
        provider_field,
        identity_field,
    ];

    // Act
    let results = declarations
        .into_iter()
        .map(serde_json::from_value::<ConnectorProfile>)
        .collect::<Vec<_>>();

    // Assert
    assert!(results.iter().all(Result::is_err));
}

#[test]
fn connector_profile_rejects_duplicate_wire_kinds_and_permissions_instead_of_normalizing_them() {
    // Arrange
    let mut kinds = serde_json::to_value(profile()).expect("wire");
    kinds["packages"][0]["kinds"] = json!(["FLEKTOR.HTTP:REQUEST", "FLEKTOR.HTTP:REQUEST"]);
    let mut permissions = serde_json::to_value(profile()).expect("wire");
    permissions["permissions"] = json!(["schema.resolve", "schema.resolve"]);
    // Act
    let kind_result = serde_json::from_value::<ConnectorProfile>(kinds);
    let permission_result = serde_json::from_value::<ConnectorProfile>(permissions);

    // Assert
    assert!(kind_result.is_err());
    assert!(permission_result.is_err());
}

#[test]
fn connector_profile_rejects_invalid_and_duplicate_package_pins() {
    // Arrange
    let mut cases = Vec::new();
    let mut version = profile();
    version.contract_version = "2.0.0".into();
    cases.push(version);
    let mut duplicate = profile();
    duplicate.packages.push(duplicate.packages[0].clone());
    cases.push(duplicate);
    for key in ["packageId", "namespace", "version", "descriptorDigest"] {
        let mut wire = serde_json::to_value(profile()).expect("wire");
        wire["packages"][0][key] = json!("");
        cases.push(serde_json::from_value(wire).expect("shape"));
    }
    let mut kinds = profile();
    kinds.packages[0].kinds.clear();
    cases.push(kinds);
    let mut kind = profile();
    kind.packages[0].kinds = ["INVALID".into()].into();
    cases.push(kind);
    let mut duplicate_kind = profile();
    let mut other = duplicate_kind.packages[0].clone();
    other.package_id = "other".into();
    duplicate_kind.packages.push(other);
    cases.push(duplicate_kind);
    // Act
    let results = cases
        .iter()
        .map(ConnectorProfile::validate)
        .collect::<Vec<_>>();

    // Assert
    for result in results {
        assert_eq!(result.expect_err("invalid").code, CAPABILITY_INVALID);
    }
}

#[test]
fn connector_profile_rejects_invalid_and_duplicate_provider_bindings() {
    // Arrange
    let mut cases = Vec::new();
    let mut duplicate = profile();
    duplicate.bindings.push(duplicate.bindings[0].clone());
    cases.push(duplicate);
    for key in [
        "capability",
        "descriptorDigest",
        "requestSchemaDigest",
        "responseSchemaDigest",
    ] {
        let mut wire = serde_json::to_value(profile()).expect("wire");
        wire["bindings"][0][key] = json!("");
        cases.push(serde_json::from_value(wire).expect("shape"));
    }
    for key in ["id", "version"] {
        let mut wire = serde_json::to_value(profile()).expect("wire");
        wire["bindings"][0]["provider"][key] = json!("");
        cases.push(serde_json::from_value(wire).expect("shape"));
    }
    let mut permission = profile();
    permission.permissions.insert(" ".into());
    cases.push(permission);
    // Act
    let results = cases
        .iter()
        .map(ConnectorProfile::validate)
        .collect::<Vec<_>>();

    // Assert
    for result in results {
        assert_eq!(result.expect_err("invalid").code, CAPABILITY_INVALID);
    }
}

#[test]
fn connector_profile_bindings_verify_exact_descriptor_and_schema_identity() {
    // Arrange
    let catalog = catalog();
    let descriptor = &catalog.capabilities[0];
    let binding = ConnectorProviderBinding::from_descriptor(catalog.provider.clone(), descriptor);
    let mut cases = Vec::new();
    for key in [
        "capability",
        "descriptorDigest",
        "requestSchemaDigest",
        "responseSchemaDigest",
    ] {
        let mut wire = serde_json::to_value(&binding).expect("wire");
        wire[key] = json!("changed");
        cases.push(serde_json::from_value::<ConnectorProviderBinding>(wire).expect("shape"));
    }
    // Act
    let profile_validation = profile().validate();
    let binding_validation = binding.verify(descriptor);
    let requirement = binding.requirement();
    let mismatches = cases
        .iter()
        .map(|candidate| candidate.verify(descriptor))
        .collect::<Vec<_>>();

    // Assert
    profile_validation.expect("valid profile");
    binding_validation.expect("exact identity");
    assert_eq!(requirement.name, HTTP_REQUEST_CAPABILITY);
    for result in mismatches {
        assert_eq!(
            result.expect_err("mismatch").code,
            CAPABILITY_SCHEMA_INCOMPATIBLE
        );
    }
}

#[test]
fn package_pins_capture_and_verify_package_identity() {
    // Arrange
    let package =
        StaticConnectorPackage::from_registrations("acme.test", "acme.test", "1.0.0", Vec::new());
    let pin = ConnectorPackagePin::from_package(&package);
    let mut changed = pin.clone();
    changed.version = "2.0.0".into();
    let invalid_package =
        StaticConnectorPackage::from_registrations("acme.test", "acme.test", "invalid", Vec::new());

    // Act
    let valid_result = pin.verify(&package);
    let changed_result = changed.verify(&package);
    let invalid_package_result = pin.verify(&invalid_package);

    // Assert
    assert!(valid_result.is_ok());
    assert!(pin.kinds.is_empty());
    assert_eq!(
        changed_result.expect_err("identity mismatch").code,
        CAPABILITY_INVALID
    );
    assert_eq!(
        invalid_package_result.expect_err("invalid package").code,
        CAPABILITY_INVALID
    );
}
