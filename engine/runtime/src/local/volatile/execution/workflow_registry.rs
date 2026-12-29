use super::*;
use crate::domain::context;
use crate::domain::entity::EntityRegistrationDecision;
use crate::domain::workflow::RegistrationDecision;

#[async_trait]
impl ExecutionWorkflowRegistryStore for VolatileExecutionStore {
    async fn count_organization_registrations(
        &self,
        organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let workflows = self
            .workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .organization_registration_count(organization_id);
        let entities = self
            .entity_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .organization_registration_count(organization_id);
        let source_bindings = self
            .source_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .filter(|(scope, _)| scope.organization_id == organization_id)
            .count();
        Ok(OrganizationRegistrationRemoval {
            workflows,
            entities,
            source_bindings,
        })
    }

    async fn remove_organization_registrations(
        &self,
        organization_id: &str,
    ) -> Result<OrganizationRegistrationRemoval, CoreError> {
        Component::validate(organization_id, "organization_id")?;
        let workflows = self
            .workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove_organization(organization_id);
        let entities = self
            .entity_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove_organization(organization_id);
        let mut source_bindings = self
            .source_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let before = source_bindings.len();
        source_bindings.retain(|(scope, _), _| scope.organization_id != organization_id);
        Ok(OrganizationRegistrationRemoval {
            workflows,
            entities,
            source_bindings: before - source_bindings.len(),
        })
    }

    async fn register_workflow(
        &self,
        record: WorkflowRegistryRecord,
    ) -> Result<RegistrationDecision, CoreError> {
        self.register_workflow_immediate(record)
    }

    async fn register_entity(
        &self,
        record: EntityRegistryRecord,
    ) -> Result<EntityRegistrationDecision, CoreError> {
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        self.entity_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .register(record.registration)
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })
    }

    async fn lookup_workflow(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let registration = self
            .workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lookup(scope, definition_id, selector)
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
        Ok(registration.map(WorkflowRegistryRecord::new))
    }

    async fn lookup_workflow_for_start(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<WorkflowRegistryRecord>, CoreError> {
        let registry = self
            .workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let registration = registry
            .lookup(scope, definition_id, selector)
            .map_err(WorkflowRegistryError::into_core_error)?;
        if let Some(registration) = &registration
            && registry.is_version_disabled(scope, definition_id, registration.version)
        {
            return Err(CoreError::WorkflowVersionDisabled {
                workflow_id: definition_id.to_owned(),
                version: registration.version.to_string(),
            });
        }
        Ok(registration.map(WorkflowRegistryRecord::new))
    }

    async fn update_workflow_tag(
        &self,
        scope: &ProductScope,
        mutation: WorkflowTagMutation,
    ) -> Result<TagUpdate, CoreError> {
        self.workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .update_tag_with_context(scope, &mutation)
            .map_err(WorkflowRegistryError::into_core_error)
    }

    async fn set_workflow_version_disabled(
        &self,
        scope: &ProductScope,
        mutation: WorkflowVersionMutation,
    ) -> Result<VersionDisableUpdate, CoreError> {
        self.workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .set_version_disabled(
                scope,
                &mutation.workflow_id,
                mutation.version,
                mutation.disabled,
                mutation.expected_revision,
                mutation.context,
            )
            .map_err(WorkflowRegistryError::into_core_error)
    }

    async fn workflow_tag_history(
        &self,
        scope: &ProductScope,
        workflow_id: &str,
        tag: &str,
    ) -> Result<Vec<TagHistoryEntry>, CoreError> {
        Ok(self
            .workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .tag_history(scope, workflow_id, tag)
            .to_vec())
    }

    async fn list_workflow_versions(
        &self,
        scope: &ProductScope,
        query: WorkflowVersionsQuery,
    ) -> Result<WorkflowVersionPage, CoreError> {
        let mut counts = BTreeMap::<Version, u64>::new();
        self.views.for_each(|view| {
            if view.status.is_terminal() {
                return;
            }
            let Some(binding) = view.pins.definition.as_ref() else {
                return;
            };
            if binding.scope == *scope && binding.definition_id == query.workflow_id {
                let count = counts.entry(binding.version).or_default();
                *count = count.saturating_add(1);
            }
        });
        self.workflow_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .version_page(
                scope,
                &query.workflow_id,
                query.after,
                query.limit,
                &counts,
                false,
            )
            .map_err(WorkflowRegistryError::into_core_error)
    }

    async fn lookup_entity(
        &self,
        scope: &context::ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<EntityRegistryRecord>, CoreError> {
        let registration = self
            .entity_registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .lookup(scope, definition_id, selector)
            .map_err(|error| CoreError::Store {
                reason: error.to_string(),
            })?;
        Ok(registration.map(EntityRegistryRecord::new))
    }

    async fn register_source_binding(
        &self,
        record: SourceBindingRecord,
    ) -> Result<SourceBindingRecord, CoreError> {
        record
            .validate()
            .map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        let key = record.binding.key();
        let mut bindings = self
            .source_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(existing) = bindings.get(&key) {
            if existing.binding == record.binding {
                return Ok(existing.clone());
            }
            record.binding.can_replace(&existing.binding)?;
        }
        bindings.insert(key, record.clone());
        Ok(record)
    }

    async fn set_source_binding_status(
        &self,
        binding: &SourceBindingRef,
        status: SourceBindingStatus,
    ) -> Result<SourceBindingRecord, CoreError> {
        let key = (binding.scope.clone(), binding.binding_id.clone());
        let mut bindings = self
            .source_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let record = bindings.get_mut(&key).ok_or(CoreError::ExecutionConflict)?;
        record.transition_status(binding.revision, status)?;
        Ok(record.clone())
    }

    async fn lookup_source_binding(
        &self,
        binding: &SourceBindingRef,
    ) -> Result<Option<SourceBindingRecord>, CoreError> {
        let key = (binding.scope.clone(), binding.binding_id.clone());
        Ok(self
            .source_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&key)
            .filter(|record| record.binding.revision == binding.revision)
            .cloned())
    }

    async fn list_source_bindings(
        &self,
        _context: &NodeContext,
    ) -> Result<Vec<SourceBindingRecord>, CoreError> {
        Ok(self
            .source_bindings
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect())
    }
}
