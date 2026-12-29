use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

use crate::domain::context::{EntityAccess, ProductScope};
use crate::domain::error::CoreError;
use crate::domain::utils::{CanonicalJson, Component, Version};
use crate::domain::workflow::{
    DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, ReceiptOutcome, SchemaLimits,
    SchemaValidator, VersionSelector,
};

/// Current serialized schema version for entity definitions.
pub const ENTITY_DEFINITION_SCHEMA_VERSION: u32 = 1;
/// Domain-separation prefix used when hashing canonical entity definitions.
pub const ENTITY_DEFINITION_DIGEST_PREFIX: &str = "flektor.entity-definition.v1\0";
/// Maximum number of handlers allowed in one entity definition.
pub const MAX_ENTITY_HANDLERS: usize = 256;
/// Current serialized schema version for entity registry records.
pub const ENTITY_REGISTRY_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
/// Failure to validate or decode a persisted entity registry record.
#[allow(missing_docs)]
pub enum EntityRegistryRecordError {
    #[error("unsupported entity registry schema {actual}")]
    UnsupportedSchema { actual: u32 },
    #[error(transparent)]
    RegistrationInvalid(#[from] CoreError),
}

impl From<EntityRegistryRecordError> for CoreError {
    fn from(error: EntityRegistryRecordError) -> Self {
        Self::Store {
            reason: error.to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Entity handler operation class and its concurrency behavior.
pub enum EntityHandlerKind {
    #[default]
    /// Mutates entity state and requires exclusive access.
    Command,
    /// Reads entity state and permits shared access.
    Query,
}

impl EntityHandlerKind {
    /// Returns whether this handler kind can mutate entity state.
    pub const fn is_mutating(self) -> bool {
        matches!(self, Self::Command)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Named entity command or query, including optional JSON input and output schemas.
#[allow(missing_docs)]
pub struct EntityHandlerDefinition {
    pub name: String,
    #[serde(default)]
    pub kind: EntityHandlerKind,
    #[serde(default)]
    pub access: EntityAccess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_schema: Option<Value>,
}

impl EntityHandlerDefinition {
    /// Creates an exclusive command handler without schemas.
    pub fn command(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: EntityHandlerKind::Command,
            access: EntityAccess::Exclusive,
            input_schema: None,
            output_schema: None,
        }
    }

    /// Creates a shared query handler without schemas.
    pub fn query(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            kind: EntityHandlerKind::Query,
            access: EntityAccess::Shared,
            input_schema: None,
            output_schema: None,
        }
    }

    /// Replaces the optional input and output validation schemas.
    pub fn with_schemas(mut self, input: Option<Value>, output: Option<Value>) -> Self {
        self.input_schema = input;
        self.output_schema = output;
        self
    }

    /// Validates the handler name, access mode, and declared JSON schemas.
    pub fn validate(&self) -> Result<(), EntityDefinitionError> {
        Component::validate(&self.name, "entity handler name")
            .map_err(|error| EntityDefinitionError::Invalid(error.to_string()))?;
        let expected_access = match self.kind {
            EntityHandlerKind::Command => EntityAccess::Exclusive,
            EntityHandlerKind::Query => EntityAccess::Shared,
        };
        if self.access != expected_access {
            return Err(EntityDefinitionError::Invalid(format!(
                "entity handler '{}' requires {:?} access for {:?}",
                self.name, expected_access, self.kind
            )));
        }
        for (name, schema) in [
            ("input_schema", self.input_schema.as_ref()),
            ("output_schema", self.output_schema.as_ref()),
        ] {
            if let Some(schema) = schema {
                let object = schema.as_object().ok_or_else(|| {
                    EntityDefinitionError::Invalid(format!(
                        "entity handler {name} must be a JSON schema object"
                    ))
                })?;
                SchemaValidator::compile(object, SchemaLimits::default()).map_err(|_issues| {
                    EntityDefinitionError::Invalid(format!(
                        "invalid entity handler {name}: {}",
                        "<redacted>"
                    ))
                })?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Versioned entity schema and the handlers that may access an entity instance.
#[allow(missing_docs)]
pub struct EntityDefinition {
    pub schema_version: u32,
    pub id: String,
    pub version: Version,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_schema: Option<Value>,
    pub handlers: Vec<EntityHandlerDefinition>,
}

impl EntityDefinition {
    /// Creates a definition with the current schema version and no handlers.
    pub fn new(id: impl Into<String>, version: Version) -> Self {
        Self {
            schema_version: ENTITY_DEFINITION_SCHEMA_VERSION,
            id: id.into(),
            version,
            state_schema: None,
            handlers: Vec::new(),
        }
    }

    /// Sets the JSON schema used to validate entity state.
    pub fn state_schema(mut self, schema: Value) -> Self {
        self.state_schema = Some(schema);
        self
    }

    /// Adds a command or query handler to the definition.
    pub fn handler(mut self, handler: EntityHandlerDefinition) -> Self {
        self.handlers.push(handler);
        self
    }

    /// Finds a handler definition by its stable name.
    pub fn handler_definition(&self, name: &str) -> Option<&EntityHandlerDefinition> {
        self.handlers.iter().find(|handler| handler.name == name)
    }

    /// Validates the schema version, handler set, names, and JSON schemas.
    pub fn validate(&self) -> Result<(), EntityDefinitionError> {
        if self.schema_version != ENTITY_DEFINITION_SCHEMA_VERSION {
            return Err(EntityDefinitionError::UnsupportedSchema(
                self.schema_version,
            ));
        }
        Component::validate(&self.id, "entity definition id")
            .map_err(|error| EntityDefinitionError::Invalid(error.to_string()))?;
        if self.handlers.is_empty() {
            return Err(EntityDefinitionError::Invalid(
                "entity definition must declare at least one handler".into(),
            ));
        }
        if self.handlers.len() > MAX_ENTITY_HANDLERS {
            return Err(EntityDefinitionError::Invalid(format!(
                "entity definition supports at most {MAX_ENTITY_HANDLERS} handlers"
            )));
        }
        let mut names = BTreeSet::new();
        for handler in &self.handlers {
            handler.validate()?;
            if !names.insert(handler.name.clone()) {
                return Err(EntityDefinitionError::DuplicateHandler(
                    handler.name.clone(),
                ));
            }
        }
        if let Some(schema) = &self.state_schema {
            let object = schema.as_object().ok_or_else(|| {
                EntityDefinitionError::Invalid(
                    "entity state_schema must be a JSON schema object".into(),
                )
            })?;
            SchemaValidator::compile(object, SchemaLimits::default()).map_err(|_issues| {
                EntityDefinitionError::Invalid(format!(
                    "invalid entity state_schema: {}",
                    "<redacted>"
                ))
            })?;
        }
        Ok(())
    }

    /// Serializes the validated definition as canonical JSON bytes.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, EntityDefinitionError> {
        self.validate()?;
        let value = CanonicalJson::canonicalize(
            &serde_json::to_value(self)
                .map_err(|error| EntityDefinitionError::Invalid(error.to_string()))?,
        );
        serde_json::to_vec(&value)
            .map_err(|error| EntityDefinitionError::Invalid(error.to_string()))
    }

    /// Computes the domain-separated digest for this definition's local artifact.
    pub fn digest(&self) -> Result<String, EntityDefinitionError> {
        Ok(self
            .artifact(DefinitionProvenance::local())?
            .digest
            .to_string())
    }

    /// Creates a staged artifact with the supplied provenance.
    pub fn artifact(
        &self,
        provenance: DefinitionProvenance,
    ) -> Result<DefinitionArtifact, EntityDefinitionError> {
        Ok(DefinitionArtifact::stage(
            self.canonical_bytes()?,
            provenance,
        ))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Scoped, versioned entity definition paired with its canonical artifact and lifecycle.
#[allow(missing_docs)]
pub struct EntityRegistration {
    pub scope: ProductScope,
    pub definition_id: String,
    pub version: Version,
    pub artifact: DefinitionArtifact,
    #[serde(default)]
    pub lifecycle: DefinitionLifecycle,
    pub definition: EntityDefinition,
}

impl EntityRegistration {
    /// Validates scope, identity, definition, artifact, and canonical content agreement.
    pub fn validate(&self) -> Result<(), CoreError> {
        self.scope.validate()?;
        Component::validate(&self.definition_id, "entity definition id")?;
        self.definition
            .validate()
            .map_err(|error| entity_error(&error))?;
        if self.definition.id != self.definition_id {
            return Err(CoreError::InvalidCommand {
                reason: "entity registration id does not match definition".into(),
            });
        }
        if self.definition.version != self.version {
            return Err(CoreError::InvalidCommand {
                reason: "entity registration version does not match definition".into(),
            });
        }
        self.artifact
            .validate()
            .map_err(|error| CoreError::PolicyRejected {
                reason: error.to_string(),
            })?;
        let expected = self
            .definition
            .artifact(self.artifact.provenance.clone())
            .map_err(|error| entity_error(&error))?;
        if expected.digest != self.artifact.digest
            || expected.canonical_bytes != self.artifact.canonical_bytes
        {
            return Err(CoreError::PolicyRejected {
                reason: "entity definition does not match definition artifact".into(),
            });
        }
        Ok(())
    }

    /// Returns a named handler or an unsupported-target error.
    pub fn handler(&self, name: &str) -> Result<&EntityHandlerDefinition, CoreError> {
        self.definition
            .handler_definition(name)
            .ok_or_else(|| CoreError::UnsupportedTarget {
                target: format!("entity handler is not registered: {name}"),
            })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
/// Invalid, duplicate, or unsupported entity definition data.
#[allow(missing_docs)]
pub enum EntityDefinitionError {
    #[error("unsupported entity definition schema {0}")]
    UnsupportedSchema(u32),
    #[error("duplicate entity handler: <redacted>")]
    DuplicateHandler(String),
    #[error("invalid entity definition: <redacted>")]
    Invalid(String),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Entity registration together with the outcome of its registry write.
#[allow(missing_docs)]
pub struct EntityRegistrationDecision {
    pub registration: EntityRegistration,
    pub outcome: ReceiptOutcome,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Versioned persistence envelope for one scoped entity registration.
#[allow(missing_docs)]
pub struct EntityRegistryRecord {
    pub schema_version: u32,
    pub registration: EntityRegistration,
}

impl EntityRegistryRecord {
    /// Wraps a registration in the current registry record schema.
    pub fn new(registration: EntityRegistration) -> Self {
        Self {
            schema_version: ENTITY_REGISTRY_SCHEMA_VERSION,
            registration,
        }
    }

    /// Checks the record schema version and validates its registration.
    pub fn validate(&self) -> Result<(), EntityRegistryRecordError> {
        if self.schema_version != ENTITY_REGISTRY_SCHEMA_VERSION {
            return Err(EntityRegistryRecordError::UnsupportedSchema {
                actual: self.schema_version,
            });
        }
        self.registration
            .validate()
            .map_err(EntityRegistryRecordError::RegistrationInvalid)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
/// Error returned by in-memory entity registry operations.
#[allow(missing_docs)]
pub enum EntityRegistryError {
    #[error("entity registration already exists with a different fingerprint")]
    RegistrationConflict,
    #[error("entity registration failed definition validation or trust")]
    RegistrationRejected,
    #[error("entity registration not found")]
    NotFound,
    #[error("entity registry lock is poisoned")]
    LockPoisoned,
    #[error("entity registry persistence failed: <redacted>")]
    Persistence(String),
}

#[derive(Clone, Debug, Default)]
/// In-memory entity registrations and version-tag mappings used by the domain registry.
pub struct EntityRegistryState {
    registrations: BTreeMap<String, BTreeMap<Version, EntityRegistration>>,
    tags: BTreeMap<String, BTreeMap<String, Version>>,
}

impl EntityRegistryState {
    /// Returns all registrations stored in this state.
    pub fn registrations(&self) -> Vec<EntityRegistration> {
        self.registrations
            .values()
            .flat_map(|versions| versions.values().cloned())
            .collect()
    }

    /// Removes entity registrations for one organization.
    /// Removes every registration and version tag owned by an organization.
    pub fn remove_organization(&mut self, organization_id: &str) -> usize {
        let prefix = format!("{organization_id}/");
        let removed = self
            .registrations
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(_, versions)| versions.len())
            .sum();
        self.registrations
            .retain(|key, _| !key.starts_with(&prefix));
        self.tags.retain(|key, _| !key.starts_with(&prefix));
        removed
    }

    /// Counts registered entity versions owned by an organization.
    pub fn organization_registration_count(&self, organization_id: &str) -> usize {
        let prefix = format!("{organization_id}/");
        self.registrations
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(_, versions)| versions.len())
            .sum()
    }

    /// Restores a registration from persistence, rejecting conflicting content.
    pub fn restore(&mut self, registration: EntityRegistration) -> Result<(), EntityRegistryError> {
        registration
            .validate()
            .map_err(|_| EntityRegistryError::RegistrationRejected)?;
        let key = entity_registry_key(&registration.scope, &registration.definition_id);
        if self
            .registrations
            .get(&key)
            .and_then(|versions| versions.get(&registration.version))
            .is_some_and(|existing| existing.artifact.digest != registration.artifact.digest)
        {
            return Err(EntityRegistryError::RegistrationConflict);
        }
        self.registrations
            .entry(key)
            .or_default()
            .insert(registration.version, registration);
        Ok(())
    }

    /// Registers a new version or returns the existing receipt when the content is identical.
    pub fn register(
        &mut self,
        registration: EntityRegistration,
    ) -> Result<EntityRegistrationDecision, EntityRegistryError> {
        registration
            .validate()
            .map_err(|_| EntityRegistryError::RegistrationRejected)?;
        let key = entity_registry_key(&registration.scope, &registration.definition_id);
        if let Some(existing) = self
            .registrations
            .get(&key)
            .and_then(|versions| versions.get(&registration.version))
        {
            if existing.artifact.digest == registration.artifact.digest {
                return Ok(EntityRegistrationDecision {
                    registration: existing.clone(),
                    outcome: ReceiptOutcome::Deduplicated,
                });
            }
            return Err(EntityRegistryError::RegistrationConflict);
        }
        self.registrations
            .entry(key)
            .or_default()
            .insert(registration.version, registration.clone());
        Ok(EntityRegistrationDecision {
            registration,
            outcome: ReceiptOutcome::Created,
        })
    }

    /// Resolves a registration by exact version, latest version, or version tag.
    pub fn lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError> {
        let key = entity_registry_key(scope, definition_id);
        let versions = self.registrations.get(&key);
        let version = match selector {
            VersionSelector::Version(version) => Some(version),
            VersionSelector::Latest => versions.and_then(|items| items.keys().next_back().copied()),
            VersionSelector::Deployment => self
                .tags
                .get(&key)
                .and_then(|items| items.get("deployment").copied()),
            VersionSelector::Tag(tag) => self
                .tags
                .get(&key)
                .and_then(|items| items.get(&tag).copied()),
        };
        Ok(version.and_then(|version| versions.and_then(|items| items.get(&version).cloned())))
    }

    /// Binds a version tag to an already registered entity version.
    pub fn bind_tag(
        &mut self,
        scope: &ProductScope,
        definition_id: &str,
        tag: String,
        target: Version,
    ) -> Result<(), EntityRegistryError> {
        let key = entity_registry_key(scope, definition_id);
        if !self
            .registrations
            .get(&key)
            .is_some_and(|versions| versions.contains_key(&target))
        {
            return Err(EntityRegistryError::NotFound);
        }
        self.tags.entry(key).or_default().insert(tag, target);
        Ok(())
    }
}

fn entity_registry_key(scope: &ProductScope, definition_id: &str) -> String {
    format!("{}/{}", scope.canonical_key(), definition_id)
}

fn entity_error(error: &EntityDefinitionError) -> CoreError {
    CoreError::InvalidCommand {
        reason: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::EntityRegistration;
    use crate::domain::context::{EntityAccess, ProductScope};
    use crate::domain::entity::{
        EntityDefinition, EntityDefinitionError, EntityHandlerDefinition, EntityHandlerKind,
        EntityRegistryState,
    };
    use crate::domain::utils::Version;
    use crate::domain::workflow::{DefinitionProvenance, ReceiptOutcome};
    use serde_json::json;

    fn definition() -> EntityDefinition {
        EntityDefinition::new("inventory", Version::init())
            .handler(EntityHandlerDefinition::command("reserve"))
            .handler(EntityHandlerDefinition::query("read"))
    }

    #[test]
    fn an_entity_definition_validates_and_has_a_stable_digest() {
        let first = definition();
        let second = definition();

        assert!(first.validate().is_ok());
        assert_eq!(first.digest().unwrap(), second.digest().unwrap());
    }

    #[test]
    fn command_and_query_access_are_semantically_distinct() {
        let mut query = EntityHandlerDefinition::query("read");
        query.access = EntityAccess::Exclusive;

        assert!(query.validate().is_err());
        assert!(EntityHandlerKind::Command.is_mutating());
        assert!(!EntityHandlerKind::Query.is_mutating());
    }

    #[test]
    fn duplicate_handlers_and_invalid_schemas_are_rejected() {
        let duplicate = EntityDefinition::new("inventory", Version::init())
            .handler(EntityHandlerDefinition::command("reserve"))
            .handler(EntityHandlerDefinition::command("reserve"));
        assert!(matches!(
            duplicate.validate(),
            Err(EntityDefinitionError::DuplicateHandler(_))
        ));

        let invalid = EntityDefinition::new("inventory", Version::init()).handler(
            EntityHandlerDefinition::command("reserve")
                .with_schemas(Some(json!({"type": "not-a-schema"})), None),
        );
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn registrations_are_deduplicated_and_resolved_by_version() {
        use crate::domain::context::ProductScope;
        use crate::domain::workflow::{DefinitionProvenance, VersionSelector};

        let definition = definition();
        let artifact = definition
            .artifact(DefinitionProvenance::local())
            .expect("artifact");
        let registration = EntityRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "inventory".into(),
            version: Version::init(),
            artifact,
            lifecycle: Default::default(),
            definition,
        };
        let mut state = EntityRegistryState::default();
        let first = state.register(registration.clone()).expect("register");
        let duplicate = state.register(registration).expect("deduplicate");

        assert_eq!(first.outcome, ReceiptOutcome::Created);
        assert_eq!(duplicate.outcome, ReceiptOutcome::Deduplicated);
        assert!(
            state
                .lookup(
                    &first.registration.scope,
                    "inventory",
                    VersionSelector::Latest
                )
                .expect("lookup")
                .is_some()
        );
    }

    #[test]
    fn organization_removal_clears_only_owned_entity_registrations() {
        let definition = definition();
        let artifact = definition
            .artifact(DefinitionProvenance::local())
            .expect("artifact");
        let organization = EntityRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "inventory".into(),
            version: Version::init(),
            artifact,
            lifecycle: Default::default(),
            definition,
        };
        let mut other_organization = organization.clone();
        other_organization.scope.organization_id = "org-2".into();
        let mut state = EntityRegistryState::default();
        state
            .register(organization)
            .expect("register organization entity");
        state
            .register(other_organization)
            .expect("register other organization entity");

        let removed = state.remove_organization("org");

        assert_eq!(removed, 1);
        assert_eq!(state.organization_registration_count("org"), 0);
        assert_eq!(state.organization_registration_count("org-2"), 1);
    }
}
