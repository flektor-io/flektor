use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::context::InvocationTarget;
use crate::domain::error::CoreError;
use crate::domain::utils::Component;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
/// Validated entity key bounded for use in canonical entity identities.
pub struct EntityKey(String);

impl EntityKey {
    /// Maximum number of bytes accepted for an entity key.
    pub const MAX_LEN: usize = 256;

    /// Validates and constructs an entity key.
    pub fn new(value: impl Into<String>) -> Result<Self, CoreError> {
        let value = value.into();
        Component::validate_bounded(&value, "entity key", Self::MAX_LEN)?;
        Ok(Self(value))
    }

    /// Returns the key's original text.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for EntityKey {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Scoped identity of a durable entity instance.
pub struct EntityRef {
    /// Organization that owns the entity.
    pub organization_id: String,
    /// Project that owns the entity.
    pub project_id: String,
    /// Namespace containing the entity service.
    pub namespace: String,
    /// Environment containing the entity instance.
    pub environment: String,
    /// Entity service name.
    pub service: String,
    /// Key identifying the entity within its service.
    pub key: EntityKey,
}

impl EntityRef {
    /// Creates a scoped entity identity after validating all components.
    pub fn new(
        organization_id: impl Into<String>,
        project_id: impl Into<String>,
        namespace: impl Into<String>,
        environment: impl Into<String>,
        service: impl Into<String>,
        key: EntityKey,
    ) -> Result<Self, CoreError> {
        let entity = Self {
            organization_id: organization_id.into(),
            project_id: project_id.into(),
            namespace: namespace.into(),
            environment: environment.into(),
            service: service.into(),
            key,
        };
        entity.validate()?;
        Ok(entity)
    }

    /// Validates each scope component and the entity key's length and content.
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate_bounded(&self.organization_id, "organization_id", 256)?;
        Component::validate_bounded(&self.project_id, "project_id", 256)?;
        Component::validate_bounded(&self.namespace, "namespace", 256)?;
        Component::validate_bounded(&self.environment, "environment", 256)?;
        Component::validate_bounded(&self.service, "service", 256)?;
        EntityKey::new(self.key.as_str().to_owned())?;
        Ok(())
    }

    /// Returns the percent-encoded canonical identity used in entity paths.
    pub fn canonical(&self) -> String {
        format!(
            "entity:{}/{}/{}/{}/{}/{}",
            InvocationTarget::canonical_component(&self.organization_id),
            InvocationTarget::canonical_component(&self.project_id),
            InvocationTarget::canonical_component(&self.namespace),
            InvocationTarget::canonical_component(&self.environment),
            InvocationTarget::canonical_component(&self.service),
            InvocationTarget::canonical_component(self.key.as_str()),
        )
    }

    /// Returns a stable SHA-256 identifier that does not expose the raw components.
    pub fn hashed(&self) -> String {
        let mut digest = Sha256::new();
        digest.update(self.organization_id.as_bytes());
        digest.update([0]);
        digest.update(self.project_id.as_bytes());
        digest.update([0]);
        digest.update(self.namespace.as_bytes());
        digest.update([0]);
        digest.update(self.environment.as_bytes());
        digest.update([0]);
        digest.update(self.service.as_bytes());
        digest.update([0]);
        digest.update(self.key.as_str().as_bytes());
        format!("ent_{}", hex::encode(digest.finalize()))
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{EntityKey, EntityRef};
    use serde_json::json;

    fn entity_ref() -> EntityRef {
        EntityRef::new(
            "org",
            "proj",
            "ns",
            "prod",
            "carts",
            EntityKey::new("cart-1").expect("valid key"),
        )
        .expect("valid entity")
    }

    #[test]
    fn an_entity_key_is_bounded_and_renders_as_its_text() {
        // Arrange
        let raw = "cart-1";

        // Act
        let key = EntityKey::new(raw).expect("valid key");
        let empty = EntityKey::new("   ");
        let oversized = EntityKey::new("x".repeat(EntityKey::MAX_LEN + 1));

        // Assert
        assert_eq!(key.as_str(), raw);
        assert_eq!(key.to_string(), raw);
        assert!(empty.is_err());
        assert!(oversized.is_err());
    }

    #[test]
    fn a_well_formed_entity_reference_validates() {
        // Arrange
        let entity = entity_ref();

        // Act
        let result = entity.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn every_blank_component_is_rejected() {
        // Arrange
        let key = EntityKey::new("cart-1").expect("valid key");
        let blanks = [
            EntityRef::new("  ", "proj", "ns", "prod", "carts", key.clone()),
            EntityRef::new("org", "  ", "ns", "prod", "carts", key.clone()),
            EntityRef::new("org", "proj", "  ", "prod", "carts", key.clone()),
            EntityRef::new("org", "proj", "ns", "  ", "carts", key.clone()),
            EntityRef::new("org", "proj", "ns", "prod", "  ", key),
        ];

        // Act
        let rejected = blanks.iter().filter(|result| result.is_err()).count();

        // Assert
        assert_eq!(rejected, blanks.len());
    }

    #[test]
    fn the_canonical_form_percent_encodes_every_component() {
        // Arrange
        let entity = EntityRef::new(
            "org/1",
            "proj",
            "ns",
            "prod",
            "carts",
            EntityKey::new("cart 1").expect("valid key"),
        )
        .expect("valid entity");

        // Act
        let canonical = entity.canonical();

        // Assert
        assert_eq!(canonical, "entity:org%2F1/proj/ns/prod/carts/cart%201");
    }

    #[test]
    fn the_hashed_form_is_stable_and_separates_different_entities() {
        // Arrange
        let entity = entity_ref();
        let other = EntityRef::new(
            "org",
            "proj",
            "ns",
            "prod",
            "carts",
            EntityKey::new("cart-2").expect("valid key"),
        )
        .expect("valid entity");

        // Act
        let first = entity.hashed();
        let second = entity.hashed();
        let different = other.hashed();

        // Assert
        assert_eq!(first, second);
        assert_ne!(first, different);
        assert!(first.starts_with("ent_"));
    }

    #[test]
    fn an_entity_reference_round_trips_through_camel_case_json() {
        // Arrange
        let entity = entity_ref();

        // Act
        let encoded = serde_json::to_value(&entity).expect("serialize");
        let decoded: EntityRef = serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert_eq!(encoded["organizationId"], json!("org"));
        assert_eq!(encoded["key"], json!("cart-1"));
        assert_eq!(decoded, entity);
    }

    #[test]
    fn entity_keys_are_ordered_and_hashable() {
        // Arrange
        let first = EntityKey::new("a").expect("valid key");
        let second = EntityKey::new("b").expect("valid key");

        // Act
        let mut keys = vec![second.clone(), first.clone()];
        keys.sort();

        // Assert
        assert_eq!(keys, vec![first, second]);
    }
}
