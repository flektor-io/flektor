use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::domain::context::ProductScope;
use crate::domain::utils::Version;
use crate::domain::workflow::WorkflowRegistryError;

use super::{RegistryState, TagUpdate, registry_key};

pub const MAX_WORKFLOW_TAG_HISTORY: usize = 100;
pub const MAX_WORKFLOW_VERSION_PAGE_SIZE: usize = 100;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegistryMutationContext {
    pub actor: String,
    pub reason: String,
    pub command_id: String,
    pub at: DateTime<Utc>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowTagMutation {
    pub workflow_id: String,
    pub tag: String,
    pub expected_version: Option<Version>,
    pub target_version: Version,
    pub expected_revision: u64,
    pub context: RegistryMutationContext,
}

impl WorkflowTagMutation {
    pub fn new(
        workflow_id: impl Into<String>,
        tag: impl Into<String>,
        expected_version: Option<Version>,
        target_version: Version,
        expected_revision: u64,
        context: RegistryMutationContext,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            tag: tag.into(),
            expected_version,
            target_version,
            expected_revision,
            context,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowVersionMutation {
    pub workflow_id: String,
    pub version: Version,
    pub disabled: bool,
    pub expected_revision: u64,
    pub context: RegistryMutationContext,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowVersionsQuery {
    pub workflow_id: String,
    pub after: Option<Version>,
    pub limit: usize,
}

impl RegistryMutationContext {
    pub fn validate(&self) -> Result<(), WorkflowRegistryError> {
        if self.actor.trim().is_empty()
            || self.reason.trim().is_empty()
            || self.reason.len() > 1024
            || self.command_id.trim().is_empty()
            || self.command_id.len() > 128
            || !self
                .command_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(WorkflowRegistryError::RegistrationRejected);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "state",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum VersionStatus {
    Active,
    Disabled {
        reason: String,
        actor: String,
        changed_at: DateTime<Utc>,
    },
}

impl VersionStatus {
    pub const fn is_disabled(&self) -> bool {
        matches!(self, Self::Disabled { .. })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TagHistoryEntry {
    pub scope: ProductScope,
    pub workflow_id: String,
    pub tag: String,
    pub previous: Option<Version>,
    pub current: Version,
    pub actor: String,
    pub reason: String,
    pub at: DateTime<Utc>,
    pub command_id: String,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VersionDisableUpdate {
    pub version: Version,
    pub status: VersionStatus,
    pub revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowVersionSummary {
    pub version: Version,
    pub status: VersionStatus,
    pub tags: Vec<String>,
    pub active_executions: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowVersionPage {
    pub items: Vec<WorkflowVersionSummary>,
    pub next_after: Option<Version>,
    pub active_counts_approximate: bool,
    pub revision: u64,
}

impl RegistryState {
    pub fn revision(&self, scope: &ProductScope, definition_id: &str) -> u64 {
        self.revisions
            .get(&registry_key(scope, definition_id))
            .copied()
            .unwrap_or_default()
    }

    pub fn update_tag_with_context(
        &mut self,
        scope: &ProductScope,
        mutation: &WorkflowTagMutation,
    ) -> Result<TagUpdate, WorkflowRegistryError> {
        mutation.context.validate()?;
        let definition_id = mutation.workflow_id.as_str();
        let key = registry_key(scope, definition_id);
        let current_revision = self.revision(scope, definition_id);
        if current_revision != mutation.expected_revision {
            return Err(WorkflowRegistryError::AdminRevisionConflict {
                expected: mutation.expected_revision,
                actual: current_revision,
            });
        }
        let current_version = self
            .tags
            .get(&key)
            .and_then(|tags| tags.get(&mutation.tag))
            .copied();
        if current_version != mutation.expected_version {
            return self.update_tag(
                scope,
                definition_id,
                mutation.tag.clone(),
                mutation.expected_version,
                mutation.target_version,
            );
        }
        if self
            .version_status(&key, mutation.target_version)
            .is_disabled()
        {
            return Err(WorkflowRegistryError::VersionDisabled {
                workflow_id: definition_id.to_owned(),
                version: mutation.target_version,
            });
        }
        let next_revision = if current_version == Some(mutation.target_version) {
            current_revision
        } else {
            current_revision
                .checked_add(1)
                .ok_or(WorkflowRegistryError::RevisionExhausted)?
        };
        let update = self.update_tag(
            scope,
            definition_id,
            mutation.tag.clone(),
            mutation.expected_version,
            mutation.target_version,
        )?;
        if update.previous == Some(update.current) {
            return Ok(TagUpdate {
                revision: current_revision,
                ..update
            });
        }
        self.revisions.insert(key.clone(), next_revision);
        let history_key = (key, update.tag.clone());
        let history = self.tag_history.entry(history_key).or_default();
        history.push(TagHistoryEntry {
            scope: scope.clone(),
            workflow_id: definition_id.to_owned(),
            tag: update.tag.clone(),
            previous: update.previous,
            current: update.current,
            actor: mutation.context.actor.clone(),
            reason: mutation.context.reason.clone(),
            at: mutation.context.at,
            command_id: mutation.context.command_id.clone(),
            revision: next_revision,
        });
        if history.len() > MAX_WORKFLOW_TAG_HISTORY {
            history.drain(..history.len() - MAX_WORKFLOW_TAG_HISTORY);
        }
        Ok(TagUpdate {
            revision: next_revision,
            ..update
        })
    }

    pub fn set_version_disabled(
        &mut self,
        scope: &ProductScope,
        definition_id: &str,
        version: Version,
        disabled: bool,
        expected_revision: u64,
        context: RegistryMutationContext,
    ) -> Result<VersionDisableUpdate, WorkflowRegistryError> {
        context.validate()?;
        let key = registry_key(scope, definition_id);
        let current_revision = self.revision(scope, definition_id);
        if current_revision != expected_revision {
            return Err(WorkflowRegistryError::AdminRevisionConflict {
                expected: expected_revision,
                actual: current_revision,
            });
        }
        if !self
            .registrations
            .get(&key)
            .is_some_and(|versions| versions.contains_key(&version))
        {
            return Err(WorkflowRegistryError::NotFound);
        }
        let current = self.version_status(&key, version);
        if current.is_disabled() == disabled {
            return Ok(VersionDisableUpdate {
                version,
                status: current,
                revision: current_revision,
            });
        }
        if disabled
            && self
                .tags
                .get(&key)
                .is_some_and(|tags| tags.values().any(|tagged| *tagged == version))
        {
            return Err(WorkflowRegistryError::TagInUse);
        }
        let next_revision = current_revision
            .checked_add(1)
            .ok_or(WorkflowRegistryError::RevisionExhausted)?;
        let status = if disabled {
            VersionStatus::Disabled {
                reason: context.reason,
                actor: context.actor,
                changed_at: context.at,
            }
        } else {
            VersionStatus::Active
        };
        self.statuses
            .entry(key.clone())
            .or_default()
            .insert(version, status.clone());
        self.revisions.insert(key, next_revision);
        Ok(VersionDisableUpdate {
            version,
            status,
            revision: next_revision,
        })
    }

    pub fn version_status(&self, key: &str, version: Version) -> VersionStatus {
        self.statuses
            .get(key)
            .and_then(|statuses| statuses.get(&version))
            .cloned()
            .unwrap_or(VersionStatus::Active)
    }

    pub fn is_version_disabled(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        version: Version,
    ) -> bool {
        self.version_status(&registry_key(scope, definition_id), version)
            .is_disabled()
    }

    pub fn restore_version_status(
        &mut self,
        scope: &ProductScope,
        definition_id: &str,
        version: Version,
        status: VersionStatus,
    ) -> Result<(), WorkflowRegistryError> {
        let key = registry_key(scope, definition_id);
        if !self
            .registrations
            .get(&key)
            .is_some_and(|versions| versions.contains_key(&version))
        {
            return Err(WorkflowRegistryError::NotFound);
        }
        if status.is_disabled()
            && self
                .tags
                .get(&key)
                .is_some_and(|tags| tags.values().any(|tagged| *tagged == version))
        {
            return Err(WorkflowRegistryError::TagInUse);
        }
        self.statuses
            .entry(key)
            .or_default()
            .insert(version, status);
        Ok(())
    }

    pub fn restore_revision(&mut self, scope: &ProductScope, definition_id: &str, revision: u64) {
        self.revisions
            .insert(registry_key(scope, definition_id), revision);
    }

    pub fn restore_tag_history(&mut self, entry: TagHistoryEntry) {
        let key = (
            registry_key(&entry.scope, &entry.workflow_id),
            entry.tag.clone(),
        );
        let history = self.tag_history.entry(key).or_default();
        history.push(entry);
        if history.len() > MAX_WORKFLOW_TAG_HISTORY {
            history.drain(..history.len() - MAX_WORKFLOW_TAG_HISTORY);
        }
    }

    pub fn tag_history(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        tag: &str,
    ) -> &[TagHistoryEntry] {
        self.tag_history
            .get(&(registry_key(scope, definition_id), tag.to_owned()))
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub fn version_page(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        after: Option<Version>,
        limit: usize,
        active_counts: &BTreeMap<Version, u64>,
        active_counts_approximate: bool,
    ) -> Result<WorkflowVersionPage, WorkflowRegistryError> {
        let key = registry_key(scope, definition_id);
        let versions = self
            .registrations
            .get(&key)
            .ok_or(WorkflowRegistryError::NotFound)?;
        let limit = limit.clamp(1, MAX_WORKFLOW_VERSION_PAGE_SIZE);
        let mut selected = versions
            .keys()
            .copied()
            .filter(|version| after.is_none_or(|after| *version > after))
            .take(limit + 1)
            .collect::<Vec<_>>();
        let has_more = selected.len() > limit;
        if has_more {
            selected.pop();
        }
        let mut items = Vec::with_capacity(selected.len());
        for version in &selected {
            let mut tags = self
                .tags
                .get(&key)
                .into_iter()
                .flat_map(|entries| entries.iter())
                .filter_map(|(tag, tagged)| (*tagged == *version).then_some(tag.clone()))
                .collect::<Vec<_>>();
            tags.sort();
            items.push(WorkflowVersionSummary {
                version: *version,
                status: self.version_status(&key, *version),
                tags,
                active_executions: active_counts.get(version).copied().unwrap_or_default(),
            });
        }
        Ok(WorkflowVersionPage {
            next_after: has_more.then(|| selected.last().copied()).flatten(),
            items,
            active_counts_approximate,
            revision: self.revision(scope, definition_id),
        })
    }

    pub(super) fn bump_revision(&mut self, key: &str) -> Result<u64, WorkflowRegistryError> {
        let revision = self
            .revisions
            .get(key)
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or(WorkflowRegistryError::RevisionExhausted)?;
        self.revisions.insert(key.to_owned(), revision);
        Ok(revision)
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use serde_json::json;

    use super::{MAX_WORKFLOW_TAG_HISTORY, RegistryMutationContext, WorkflowTagMutation};
    use crate::domain::context::ProductScope;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, RegistryState, VersionSelector, WorkflowDocument,
        WorkflowProgram, WorkflowRegistration, WorkflowRegistryError,
    };

    fn registration(version: Version, tag: Option<&str>) -> WorkflowRegistration {
        let document = WorkflowDocument::from_json_str(
            &json!({
                "api_version": "1.0.0",
                "workflow": { "id": "orders", "entry": ["start"] },
                "nodes": [{ "id": "start", "operation": "core.mapping", "input": {} }]
            })
            .to_string(),
        )
        .expect("valid workflow document");
        WorkflowRegistration {
            scope: ProductScope::new("org", "shop", "prod").expect("valid scope"),
            definition_id: "orders".into(),
            version,
            version_tag: tag.map(str::to_owned),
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

    fn mutation_context(command_id: &str) -> RegistryMutationContext {
        RegistryMutationContext {
            actor: "operator".into(),
            reason: "release change".into(),
            command_id: command_id.into(),
            at: Utc.with_ymd_and_hms(2026, 10, 18, 12, 0, 0).unwrap(),
        }
    }

    fn production_tag_mutation(
        expected_version: Option<Version>,
        target_version: Version,
        expected_revision: u64,
        command_id: &str,
    ) -> WorkflowTagMutation {
        WorkflowTagMutation::new(
            "orders",
            "production",
            expected_version,
            target_version,
            expected_revision,
            mutation_context(command_id),
        )
    }

    #[test]
    fn moving_a_tag_records_a_bounded_revisioned_history() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register first version");
        let second = state
            .register(registration(Version::new(1, 1, 0), None))
            .expect("register second version");
        let scope = first.registration.scope.clone();

        // Act
        let update = state
            .update_tag_with_context(
                &scope,
                &production_tag_mutation(
                    Some(Version::init()),
                    second.registration.version,
                    2,
                    "move-1",
                ),
            )
            .expect("move tag");

        // Assert
        assert_eq!(update.previous, Some(Version::init()));
        assert_eq!(update.current, Version::new(1, 1, 0));
        assert_eq!(update.revision, 3);
        assert_eq!(state.tag_history(&scope, "orders", "production").len(), 1);
    }

    #[test]
    fn stale_registry_revision_rejects_tag_update() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register version");

        // Act
        let result = state.update_tag_with_context(
            &first.registration.scope,
            &production_tag_mutation(Some(Version::init()), Version::init(), 0, "stale-move"),
        );

        // Assert
        assert!(matches!(
            result,
            Err(WorkflowRegistryError::AdminRevisionConflict {
                expected: 0,
                actual: 1
            })
        ));
    }

    #[test]
    fn disabled_versions_cannot_be_selected_by_tags_or_disabled_while_tagged() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register tagged version");
        let second = state
            .register(registration(Version::new(1, 1, 0), None))
            .expect("register second version");
        let scope = first.registration.scope.clone();

        // Act
        let in_use = state.set_version_disabled(
            &scope,
            "orders",
            Version::init(),
            true,
            2,
            mutation_context("disable-1"),
        );
        let moved = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(
                Some(Version::init()),
                second.registration.version,
                2,
                "move-2",
            ),
        );
        let disabled = state
            .set_version_disabled(
                &scope,
                "orders",
                Version::init(),
                true,
                3,
                mutation_context("disable-2"),
            )
            .expect("disable untagged version");
        let selected_disabled = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(
                Some(second.registration.version),
                Version::init(),
                disabled.revision,
                "move-3",
            ),
        );

        // Assert
        assert_eq!(in_use, Err(WorkflowRegistryError::TagInUse));
        assert!(moved.is_ok());
        assert!(matches!(
            selected_disabled,
            Err(WorkflowRegistryError::VersionDisabled { .. })
        ));
    }

    #[test]
    fn disabling_a_version_advances_revision_and_page_reports_status() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), None))
            .expect("register version");
        let scope = first.registration.scope.clone();

        // Act
        let update = state
            .set_version_disabled(
                &scope,
                "orders",
                Version::init(),
                true,
                1,
                mutation_context("disable-2"),
            )
            .expect("disable version");
        let page = state
            .version_page(&scope, "orders", None, 10, &Default::default(), false)
            .expect("list versions");

        // Assert
        assert_eq!(update.revision, 2);
        assert!(update.status.is_disabled());
        assert_eq!(page.items[0].status, update.status);
        assert_eq!(page.revision, 2);
    }

    #[test]
    fn tag_history_keeps_only_the_latest_one_hundred_entries() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register first version");
        let second = state
            .register(registration(Version::new(1, 1, 0), None))
            .expect("register second version");
        let scope = first.registration.scope.clone();
        let mut target = second.registration.version;
        let mut expected_tagged = Version::init();

        // Act
        for index in 0..(MAX_WORKFLOW_TAG_HISTORY + 1) {
            let update = state
                .update_tag_with_context(
                    &scope,
                    &production_tag_mutation(
                        Some(expected_tagged),
                        target,
                        state.revision(&scope, "orders"),
                        &format!("move-{index}"),
                    ),
                )
                .expect("move tag");
            expected_tagged = target;
            target = if target == Version::init() {
                second.registration.version
            } else {
                Version::init()
            };
            assert!(update.revision > 0);
        }

        // Assert
        assert_eq!(
            state.tag_history(&scope, "orders", "production").len(),
            MAX_WORKFLOW_TAG_HISTORY
        );
    }

    #[test]
    fn rollback_restores_the_tag_target_without_changing_registration_versions() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register first version");
        let second = state
            .register(registration(Version::new(1, 1, 0), None))
            .expect("register second version");
        let scope = first.registration.scope.clone();
        let before = state.lookup(&scope, "orders", VersionSelector::Version(Version::init()));

        // Act
        let promoted = state
            .update_tag_with_context(
                &scope,
                &production_tag_mutation(
                    Some(Version::init()),
                    second.registration.version,
                    2,
                    "promote",
                ),
            )
            .expect("promote version");
        let rolled_back = state
            .update_tag_with_context(
                &scope,
                &production_tag_mutation(
                    Some(second.registration.version),
                    Version::init(),
                    promoted.revision,
                    "rollback",
                ),
            )
            .expect("roll back tag");
        let after = state.lookup(&scope, "orders", VersionSelector::Version(Version::init()));
        let tagged = state.lookup(&scope, "orders", VersionSelector::Tag("production".into()));

        // Assert
        assert_eq!(rolled_back.current, Version::init());
        assert_eq!(before, after);
        assert_eq!(tagged, before);
    }

    #[test]
    fn missing_tag_target_and_stale_revision_leave_the_tag_unchanged() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register version");
        let scope = first.registration.scope.clone();

        // Act
        let missing = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(
                Some(Version::init()),
                Version::new(9, 0, 0),
                1,
                "missing-target",
            ),
        );
        let stale = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(
                Some(Version::init()),
                Version::new(1, 0, 0),
                0,
                "stale-target",
            ),
        );
        let tagged = state.lookup(&scope, "orders", VersionSelector::Tag("production".into()));

        // Assert
        assert_eq!(missing, Err(WorkflowRegistryError::NotFound));
        assert!(matches!(
            stale,
            Err(WorkflowRegistryError::AdminRevisionConflict {
                expected: 0,
                actual: 1
            })
        ));
        assert_eq!(tagged, Ok(Some(first.registration)));
    }

    #[test]
    fn concurrent_moves_with_the_same_revision_have_one_winner() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register first version");
        state
            .register(registration(Version::new(1, 1, 0), None))
            .expect("register second version");
        let scope = first.registration.scope;

        // Act
        let winner = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(Some(Version::init()), Version::new(1, 1, 0), 2, "winner"),
        );
        let loser = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(Some(Version::init()), Version::init(), 2, "loser"),
        );

        // Assert
        assert!(winner.is_ok());
        assert!(matches!(
            loser,
            Err(WorkflowRegistryError::AdminRevisionConflict {
                expected: 2,
                actual: 3
            })
        ));
    }

    #[test]
    fn revision_exhaustion_never_leaves_a_partial_registry_mutation() {
        // Arrange
        let mut state = RegistryState::default();
        let first = state
            .register(registration(Version::init(), Some("production")))
            .expect("register first version");
        state
            .register(registration(Version::new(1, 1, 0), None))
            .expect("register second version");
        let scope = first.registration.scope.clone();
        state.restore_revision(&scope, "orders", u64::MAX);

        // Act
        let tag_update = state.update_tag_with_context(
            &scope,
            &production_tag_mutation(
                Some(Version::init()),
                Version::new(1, 1, 0),
                u64::MAX,
                "overflow-tag",
            ),
        );
        let status_update = state.set_version_disabled(
            &scope,
            "orders",
            Version::new(1, 1, 0),
            true,
            u64::MAX,
            mutation_context("overflow-status"),
        );

        // Assert
        assert_eq!(tag_update, Err(WorkflowRegistryError::RevisionExhausted));
        assert_eq!(status_update, Err(WorkflowRegistryError::RevisionExhausted));
        assert_eq!(
            state.lookup(&scope, "orders", VersionSelector::Tag("production".into())),
            Ok(Some(first.registration))
        );
        assert!(!state.is_version_disabled(&scope, "orders", Version::new(1, 1, 0)));
        assert!(state.tag_history(&scope, "orders", "production").is_empty());
    }
}
