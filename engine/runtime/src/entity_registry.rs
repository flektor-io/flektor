use crate::contracts::ports::{EntityDefinitionRegistryPort, ExecutionStore};
use crate::domain::context::ProductScope;
use crate::domain::entity::{
    EntityRegistration, EntityRegistrationDecision, EntityRegistryError, EntityRegistryRecord,
    EntityRegistryState,
};
use crate::domain::utils::Version;
use crate::domain::workflow::VersionSelector;
use async_trait::async_trait;
use std::sync::{Arc, Mutex};

pub struct DurableEntityRegistry {
    store: Arc<dyn ExecutionStore>,
    cache: Mutex<EntityRegistryState>,
}

impl DurableEntityRegistry {
    pub fn new(store: Arc<dyn ExecutionStore>) -> Arc<Self> {
        Arc::new(Self {
            store,
            cache: Mutex::new(EntityRegistryState::default()),
        })
    }

    async fn ensure_cached(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError> {
        if matches!(&selector, VersionSelector::Version(_))
            && let Some(registration) = self
                .cache
                .lock()
                .map_err(|_| EntityRegistryError::LockPoisoned)?
                .lookup(scope, definition_id, selector.clone())?
        {
            return Ok(Some(registration));
        }

        let record = self
            .store
            .lookup_entity(scope, definition_id, selector)
            .await
            .map_err(|error| EntityRegistryError::Persistence(error.to_string()))?;
        let Some(record) = record else {
            return Ok(None);
        };
        record
            .validate()
            .map_err(|error| EntityRegistryError::Persistence(error.to_string()))?;
        let registration = record.registration;
        self.cache
            .lock()
            .map_err(|_| EntityRegistryError::LockPoisoned)?
            .restore(registration.clone())?;
        Ok(Some(registration))
    }

    pub async fn register_record(
        &self,
        record: EntityRegistryRecord,
    ) -> Result<EntityRegistrationDecision, EntityRegistryError> {
        record
            .validate()
            .map_err(|error| EntityRegistryError::Persistence(error.to_string()))?;
        let decision = self
            .store
            .register_entity(record)
            .await
            .map_err(|error| EntityRegistryError::Persistence(error.to_string()))?;
        self.cache
            .lock()
            .map_err(|_| EntityRegistryError::LockPoisoned)?
            .restore(decision.registration.clone())?;
        Ok(decision)
    }
}

#[async_trait]
impl EntityDefinitionRegistryPort for DurableEntityRegistry {
    async fn register(
        &self,
        registration: EntityRegistration,
    ) -> Result<EntityRegistrationDecision, EntityRegistryError> {
        self.register_record(EntityRegistryRecord::new(registration))
            .await
    }

    async fn lookup(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        version: &Version,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError> {
        self.ensure_cached(scope, definition_id, VersionSelector::Version(*version))
            .await
    }

    async fn lookup_selector(
        &self,
        scope: &ProductScope,
        definition_id: &str,
        selector: VersionSelector,
    ) -> Result<Option<EntityRegistration>, EntityRegistryError> {
        self.ensure_cached(scope, definition_id, selector).await
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::EntityDefinitionRegistryPort;
    use crate::domain::context::ProductScope;
    use crate::domain::entity::{EntityDefinition, EntityHandlerDefinition, EntityRegistration};
    use crate::domain::utils::Version;
    use crate::domain::workflow::{DefinitionProvenance, ReceiptOutcome, VersionSelector};
    use crate::entity_registry::DurableEntityRegistry;
    use crate::local::volatile::VolatileExecutionStore;

    fn registration() -> EntityRegistration {
        let definition = EntityDefinition::new("inventory", Version::init())
            .handler(EntityHandlerDefinition::command("reserve"));
        EntityRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "inventory".into(),
            version: Version::init(),
            artifact: definition
                .artifact(DefinitionProvenance::local())
                .expect("artifact"),
            lifecycle: Default::default(),
            definition,
        }
    }

    #[tokio::test]
    async fn durable_registry_persists_and_deduplicates_entity_definitions() {
        let store = VolatileExecutionStore::new(None);
        let registry = DurableEntityRegistry::new(store.clone());
        let first = registry.register(registration()).await.expect("register");
        let duplicate = registry.register(registration()).await.expect("duplicate");

        assert_eq!(first.outcome, ReceiptOutcome::Created);
        assert_eq!(duplicate.outcome, ReceiptOutcome::Deduplicated);
        assert!(
            registry
                .lookup_selector(
                    &first.registration.scope,
                    "inventory",
                    VersionSelector::Latest,
                )
                .await
                .expect("lookup")
                .is_some()
        );
    }
}
