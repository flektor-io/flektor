use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::domain::context::ProductScope;
use crate::domain::utils::Version;
use crate::domain::workflow::definition::validate_version_tag;
use crate::domain::workflow::{ReceiptOutcome, WorkflowRegistration, WorkflowRegistryError};

mod lifecycle;

pub use lifecycle::{
    MAX_WORKFLOW_TAG_HISTORY, MAX_WORKFLOW_VERSION_PAGE_SIZE, RegistryMutationContext,
    TagHistoryEntry, VersionDisableUpdate, VersionStatus, WorkflowTagMutation,
    WorkflowVersionMutation, WorkflowVersionPage, WorkflowVersionSummary, WorkflowVersionsQuery,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistrationDecision {
    pub registration: WorkflowRegistration,
    pub outcome: ReceiptOutcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TagUpdate {
    pub tag: String,
    pub previous: Option<Version>,
    pub current: Version,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowTagBinding {
    pub registry_key: String,
    pub tag: String,
    pub version: Version,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VersionSelector {
    Version(Version),
    Latest,
    Deployment,
    Tag(String),
}

#[derive(Clone, Debug, Default)]
pub struct RegistryState {
    registrations: BTreeMap<String, BTreeMap<Version, WorkflowRegistration>>,
    tags: BTreeMap<String, BTreeMap<String, Version>>,
    statuses: BTreeMap<String, BTreeMap<Version, VersionStatus>>,
    revisions: BTreeMap<String, u64>,
    tag_history: BTreeMap<(String, String), Vec<TagHistoryEntry>>,
}

impl RegistryState {
    #[doc(hidden)]
    /// Removes one definition body from a process-local registry cache while preserving its
    /// lifecycle and tag metadata. The durable store remains authoritative for later reloads.
    pub fn remove_cached_registration(
        &mut self,
        scope: &ProductScope,
        definition_id: &str,
        version: Version,
    ) -> bool {
        let key = registry_key(scope, definition_id);
        let Some(versions) = self.registrations.get_mut(&key) else {
            return false;
        };
        let removed = versions.remove(&version).is_some();
        if versions.is_empty() {
            self.registrations.remove(&key);
        }
        removed
    }

    pub fn tag_bindings(&self, limit: usize) -> (Vec<WorkflowTagBinding>, bool) {
        let mut bindings = Vec::with_capacity(limit);
        for (registry_key, tags) in &self.tags {
            for (tag, version) in tags {
                if bindings.len() == limit {
                    return (bindings, true);
                }
                bindings.push(WorkflowTagBinding {
                    registry_key: registry_key.clone(),
                    tag: tag.clone(),
                    version: *version,
                });
            }
        }
        (bindings, false)
    }

    pub fn registrations_in_scope(&self, scope: &ProductScope) -> Vec<WorkflowRegistration> {
        self.registrations
            .iter()
            .filter(|(key, _)| key.starts_with(&format!("{}/", scope.canonical_key())))
            .flat_map(|(_, versions)| versions.values().cloned())
            .collect()
    }

    pub fn registrations(&self) -> Vec<WorkflowRegistration> {
        self.registrations
            .values()
            .flat_map(|versions| versions.values().cloned())
            .collect()
    }

    /// Removes registrations and their lifecycle metadata for one organization.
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
        self.statuses.retain(|key, _| !key.starts_with(&prefix));
        self.revisions.retain(|key, _| !key.starts_with(&prefix));
        self.tag_history
            .retain(|(key, _), _| !key.starts_with(&prefix));
        removed
    }

    pub fn organization_registration_count(&self, organization_id: &str) -> usize {
        let prefix = format!("{organization_id}/");
        self.registrations
            .iter()
            .filter(|(key, _)| key.starts_with(&prefix))
            .map(|(_, versions)| versions.len())
            .sum()
    }

    pub fn restore(
        &mut self,
        registration: WorkflowRegistration,
    ) -> Result<(), WorkflowRegistryError> {
        registration
            .validate()
            .map_err(|_| WorkflowRegistryError::RegistrationRejected)?;
        let key = registry_key(&registration.scope, &registration.definition_id);
        if self
            .registrations
            .get(&key)
            .and_then(|versions| versions.get(&registration.version))
            .is_some_and(|existing| {
                existing.artifact.digest != registration.artifact.digest
                    || existing.program.owner_key() != registration.program.owner_key()
            })
        {
            return Err(WorkflowRegistryError::RegistrationConflict);
        }
        if let Some(tag) = &registration.version_tag {
            let has_binding = self
                .tags
                .get(&key)
                .is_some_and(|tags| tags.contains_key(tag));
            if !has_binding {
                self.bind_tag(&key, tag, registration.version)?;
            }
        }
        self.registrations
            .entry(key)
            .or_default()
            .insert(registration.version, registration);
        Ok(())
    }

    pub fn register(
        &mut self,
        registration: WorkflowRegistration,
    ) -> Result<RegistrationDecision, WorkflowRegistryError> {
        registration
            .validate()
            .map_err(|_| WorkflowRegistryError::RegistrationRejected)?;
        let key = registry_key(&registration.scope, &registration.definition_id);
        let had_tag_binding = registration.version_tag.as_ref().is_some_and(|tag| {
            self.tags
                .get(&key)
                .is_some_and(|tags| tags.contains_key(tag))
        });
        if let Some(tag) = &registration.version_tag
            && self
                .tags
                .get(&key)
                .and_then(|tags| tags.get(tag))
                .is_some_and(|existing_version| *existing_version != registration.version)
        {
            return Err(WorkflowRegistryError::RegistrationConflict);
        }
        let existing = self
            .registrations
            .get(&key)
            .and_then(|versions| versions.get(&registration.version))
            .filter(|existing| {
                existing.artifact.digest == registration.artifact.digest
                    && existing.program.owner_key() == registration.program.owner_key()
            })
            .cloned();
        if let Some(existing) = existing {
            if let Some(tag) = &registration.version_tag {
                self.bind_tag(&key, tag, existing.version)?;
                if !had_tag_binding {
                    self.bump_revision(&key)?;
                }
            }
            return Ok(RegistrationDecision {
                registration: existing,
                outcome: ReceiptOutcome::Deduplicated,
            });
        }
        if self
            .registrations
            .get(&key)
            .is_some_and(|versions| versions.contains_key(&registration.version))
        {
            return Err(WorkflowRegistryError::RegistrationConflict);
        }
        let version = registration.version;
        if let Some(tag) = registration.version_tag.clone() {
            self.bind_tag(&key, &tag, version)?;
        }
        self.registrations
            .entry(key)
            .or_default()
            .insert(version, registration.clone());
        self.bump_revision(&registry_key(
            &registration.scope,
            &registration.definition_id,
        ))?;
        Ok(RegistrationDecision {
            registration,
            outcome: ReceiptOutcome::Created,
        })
    }

    pub fn lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistration>, WorkflowRegistryError> {
        let key = registry_key(scope, definition_id);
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

    pub fn update_tag(
        &mut self,
        scope: &ProductScope,
        definition_id: &str,
        tag: String,
        expected: Option<Version>,
        target: Version,
    ) -> Result<TagUpdate, WorkflowRegistryError> {
        validate_version_tag(&tag).map_err(|_| WorkflowRegistryError::RegistrationRejected)?;
        let key = registry_key(scope, definition_id);
        if !self
            .registrations
            .get(&key)
            .is_some_and(|versions| versions.contains_key(&target))
        {
            return Err(WorkflowRegistryError::NotFound);
        }
        let previous = self.tags.get(&key).and_then(|tags| tags.get(&tag).copied());
        if previous != expected {
            return Err(WorkflowRegistryError::RegistrationConflict);
        }
        self.tags
            .entry(key)
            .or_default()
            .insert(tag.clone(), target);
        Ok(TagUpdate {
            tag,
            previous,
            current: target,
            revision: self.revision(scope, definition_id),
        })
    }

    fn bind_tag(
        &mut self,
        key: &str,
        tag: &str,
        version: Version,
    ) -> Result<(), WorkflowRegistryError> {
        validate_version_tag(tag).map_err(|_| WorkflowRegistryError::RegistrationRejected)?;
        if self
            .tags
            .get(key)
            .and_then(|tags| tags.get(tag))
            .is_some_and(|existing_version| *existing_version != version)
        {
            return Err(WorkflowRegistryError::RegistrationConflict);
        }
        self.tags
            .entry(key.to_string())
            .or_default()
            .insert(tag.to_string(), version);
        Ok(())
    }
}

fn registry_key(scope: &ProductScope, definition_id: &str) -> String {
    format!("{}/{}", scope.canonical_key(), definition_id)
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::utils::Version;
    use crate::domain::workflow::ReceiptOutcome;
    use crate::domain::workflow::WorkflowRegistryError;
    use crate::domain::workflow::{DefinitionArtifact, DefinitionProvenance, WorkflowDocument};
    use crate::domain::workflow::{RegistryState, VersionSelector};
    use crate::domain::workflow::{WorkflowProgram, WorkflowRegistration};
    use serde_json::json;

    fn registration(version: Version, tag: Option<&str>, value: i64) -> WorkflowRegistration {
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping", "with": {"value": value}}]
        }));
        WorkflowRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "orders".into(),
            version,
            version_tag: tag.map(str::to_string),
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        }
    }

    #[test]
    fn same_digest_is_deduplicated_and_tagged_lookup_is_immutable() {
        let mut state = RegistryState::default();
        let first = state.register(registration(Version::init(), Some("production"), 1));
        let duplicate = state.register(registration(Version::init(), None, 1));

        assert_eq!(
            first.expect("first registration").outcome,
            ReceiptOutcome::Created
        );
        let duplicate = duplicate.expect("duplicate registration");
        assert_eq!(duplicate.outcome, ReceiptOutcome::Deduplicated);
        assert_eq!(duplicate.registration.version, Version::init());
        assert_eq!(
            state
                .lookup(
                    &duplicate.registration.scope,
                    "orders",
                    VersionSelector::Tag("production".into())
                )
                .expect("lookup")
                .expect("tagged registration")
                .version,
            Version::init()
        );
    }

    #[test]
    fn organization_removal_clears_all_workflow_lifecycle_metadata_only_for_that_org() {
        let mut state = RegistryState::default();
        let organization = registration(Version::init(), Some("production"), 1);
        let mut other_organization = registration(Version::new(2, 0, 0), Some("production"), 2);
        other_organization.scope.organization_id = "org-2".into();
        state
            .register(organization)
            .expect("register organization workflow");
        state
            .register(other_organization)
            .expect("register other organization workflow");

        let removed = state.remove_organization("org");

        assert_eq!(removed, 1);
        assert_eq!(state.organization_registration_count("org"), 0);
        assert_eq!(state.organization_registration_count("org-2"), 1);
        assert_eq!(state.registrations().len(), 1);
    }

    #[test]
    fn registering_same_content_at_a_new_version_cannot_rebind_an_occupied_tag() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production"), 1))
            .expect("first registration");
        let same_content_new_version = registration(Version::new(1, 0, 1), Some("production"), 1);

        // Act
        let result = state.register(same_content_new_version);

        // Assert
        assert_eq!(result, Err(WorkflowRegistryError::RegistrationConflict));
        assert_eq!(state.registrations().len(), 1);
        assert_eq!(
            state
                .lookup(
                    &first.registration.scope,
                    "orders",
                    VersionSelector::Tag("production".into())
                )
                .expect("tag lookup")
                .expect("original tagged registration")
                .version,
            Version::init()
        );
    }

    #[test]
    fn tag_binding_snapshot_is_bounded_and_reports_truncation() {
        // Arrange
        let mut state = RegistryState::default();
        for index in 0..3 {
            let registration = registration(
                Version::new(1, 0, index),
                Some(&format!("tag-{index}")),
                index as i64,
            );
            state.register(registration).expect("registration");
        }

        // Act
        let (bindings, truncated) = state.tag_bindings(2);

        // Assert
        assert_eq!(bindings.len(), 2);
        assert!(truncated);
    }

    #[test]
    fn tag_updates_use_compare_and_swap_and_rollback_keeps_versions() {
        let mut state = RegistryState::default();
        let first = state.register(registration(Version::init(), Some("deployment"), 1));
        let second = state.register(registration(Version::new(1, 0, 1), None, 2));
        let scope = first.expect("first").registration.scope;
        let second = second.expect("second").registration;
        let stale = state.update_tag(
            &scope,
            "orders",
            "deployment".into(),
            Some(Version::new(8, 0, 0)),
            second.version,
        );
        assert!(stale.is_err());
        state
            .update_tag(
                &scope,
                "orders",
                "deployment".into(),
                Some(Version::init()),
                second.version,
            )
            .expect("rollback");
        assert_eq!(
            state
                .lookup(&scope, "orders", VersionSelector::Deployment)
                .expect("lookup")
                .expect("deployment")
                .version,
            second.version
        );
        assert_eq!(
            state
                .lookup(&scope, "orders", VersionSelector::Version(Version::init()))
                .expect("lookup")
                .expect("original")
                .version,
            Version::init()
        );
    }

    #[test]
    fn changed_content_at_an_occupied_version_is_rejected_without_mutating_the_registry() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), None, 1))
            .expect("first registration");
        let changed = registration(Version::init(), None, 2);

        // Act
        let result = state.register(changed);

        // Assert
        assert_eq!(first.outcome, ReceiptOutcome::Created);
        assert_eq!(result, Err(WorkflowRegistryError::RegistrationConflict));
        assert_eq!(state.registrations().len(), 1);
        assert_eq!(
            state
                .lookup(&first.registration.scope, "orders", VersionSelector::Latest,)
                .expect("lookup")
                .expect("original registration")
                .artifact
                .digest,
            first.registration.artifact.digest
        );
    }

    #[test]
    fn the_same_catalog_identity_cannot_change_owners_between_graph_and_code() {
        // Arrange
        let mut state = RegistryState::default();
        let graph = registration(Version::init(), Some("production"), 1);
        let mut code = registration(Version::init(), None, 1);
        code.program = WorkflowProgram::Extension {
            owner_key: "code".into(),
        };
        let first = state.register(graph).expect("register Graph workflow");

        // Act
        let result = state.register(code);

        // Assert
        assert_eq!(first.outcome, ReceiptOutcome::Created);
        assert_eq!(result, Err(WorkflowRegistryError::RegistrationConflict));
        assert_eq!(state.registrations().len(), 1);
        assert_eq!(
            state
                .lookup(
                    &first.registration.scope,
                    "orders",
                    VersionSelector::Tag("production".into())
                )
                .expect("lookup")
                .expect("original Graph registration")
                .program
                .owner_key(),
            "graph"
        );
    }
}
